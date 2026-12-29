"""A real Kafka-API broker (Apache Kafka, Redpanda) behind the simulator's Log and ConsumerGroup.

The tasks, the agent's tools and the verifier talk to `Log` and `ConsumerGroup`
by method name. Put a real broker behind those same names and everything above
runs unchanged; then any difference between a simulated verdict and a real one
is a place where the simulator does not tell the truth (SPEC §8).

What lives where:
- Records, partitions, watermarks and deletions: the broker.
- Committed offsets: the broker's group coordinator. `KafkaGroup` is the
  simulator's ConsumerGroup with only its `committed` dict replaced by a
  mapping that reads and writes the broker, so membership, assignment, the
  reset rules and the reset journal are the same code, not a re-implementation.
- Membership: still the simulator's. The consumer runtime polling here is the
  simulator's Consumer, so the broker's group has no live members and offset
  commits go through the admin API. (A real consumer with the real group
  protocol is the second half of the fidelity suite.)

Names are namespaced per run (`<ns>.<topic>`), and records come back under their
logical names, so DLQ origin headers and ground truth line up as in the simulator.

Two lessons from scripts/fidelity_probe.py are built in:
- An offset commit to a group the broker considers active "succeeds" as a
  request and fails per partition (UNKNOWN_MEMBER_ID). Every per-partition error
  is read and raised; otherwise a reset reports success and changes nothing.
- Looking up an offset by a timestamp after the last record returns -1; reset
  tools read that as the log end, and so does this adapter.
"""

from __future__ import annotations

import hashlib
import uuid
from collections.abc import Iterable, Iterator, MutableMapping
from typing import Any

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewPartitions, NewTopic, OffsetSpec
from confluent_kafka import ConsumerGroupTopicPartitions

from lossless.sim.group import ConsumerGroup
from lossless.sim.log import Deletion, OffsetOutOfRange, Record, UnknownTopic

TIMEOUT_S = 15.0


class BrokerError(Exception):
    """The broker refused an operation the simulator would have allowed, or failed."""


def _wait(futures: dict[Any, Any]) -> list[Any]:
    return [f.result(timeout=TIMEOUT_S) for f in futures.values()]


class Broker:
    """One connection to a broker, shared by a KafkaLog and its KafkaGroups."""

    def __init__(self, bootstrap: str, namespace: str | None = None) -> None:
        self.bootstrap = bootstrap
        self.ns = namespace or f"lossless-{uuid.uuid4().hex[:10]}"
        self.admin = AdminClient({"bootstrap.servers": bootstrap})
        self.producer = Producer({"bootstrap.servers": bootstrap, "acks": "all", "linger.ms": 0,
                                  "enable.idempotence": True})
        self.reader = Consumer({"bootstrap.servers": bootstrap, "group.id": f"{self.ns}.reader",
                                "enable.auto.commit": False, "enable.partition.eof": True,
                                "auto.offset.reset": "earliest",
                                # reads are bounded by the high watermark we just fetched, so never
                                # wait for more data to arrive (librdkafka waits up to 500 ms by default)
                                "fetch.wait.max.ms": 5, "fetch.min.bytes": 1})

    def physical(self, topic: str) -> str:
        return f"{self.ns}.{topic}"

    def logical(self, topic: str) -> str:
        prefix = f"{self.ns}."
        return topic[len(prefix):] if topic.startswith(prefix) else topic

    def close(self) -> None:
        self.producer.flush(TIMEOUT_S)
        self.reader.close()

    def drop_namespace(self) -> None:
        """Delete every topic this run created (tests clean up after themselves)."""
        md = self.admin.list_topics(timeout=TIMEOUT_S)
        mine = [t for t in md.topics if t.startswith(f"{self.ns}.")]
        if mine:
            for f in self.admin.delete_topics(mine).values():
                try:
                    f.result(timeout=TIMEOUT_S)
                except KafkaException:
                    pass


class KafkaPartition:
    def __init__(self, log: KafkaLog, topic: str, index: int) -> None:
        self._log, self.topic, self.index = log, topic, index

    def _wm(self) -> tuple[int, int]:
        lo, hi = self._log.broker.reader.get_watermark_offsets(
            TopicPartition(self._log.broker.physical(self.topic), self.index), timeout=TIMEOUT_S)
        return lo, hi

    @property
    def log_start_offset(self) -> int:
        return self._wm()[0]

    @property
    def end_offset(self) -> int:
        return self._wm()[1]

    def read(self, from_offset: int, max_records: int) -> list[Record]:
        return self._log.read(self.topic, self.index, from_offset, max_records)

    def records(self) -> list[Record]:
        lo, hi = self._wm()
        out: list[Record] = []
        while lo < hi:
            batch = self.read(lo, 500)
            if not batch:
                break
            out.extend(batch)
            lo = batch[-1].offset + 1
        return out

    def offset_for_timestamp(self, timestamp: int) -> int:
        b = self._log.broker
        tp = TopicPartition(b.physical(self.topic), self.index)
        res = _wait(b.admin.list_offsets({tp: OffsetSpec.for_timestamp(timestamp)}))[0]
        return self.end_offset if res.offset < 0 else res.offset  # -1: past the last record


class KafkaTopic:
    def __init__(self, log: KafkaLog, name: str, partitions: int, retention_ms: int | None) -> None:
        self.name, self.retention_ms = name, retention_ms
        self.partitions = [KafkaPartition(log, name, i) for i in range(partitions)]
        self._round_robin = 0

    def partition_for(self, key: bytes | None) -> int:
        """Same rule as the simulator (and librdkafka's default for keyed records: CRC32).
        Records are produced with this partition named, so both worlds place them alike."""
        import zlib
        if key is None:
            p = self._round_robin % len(self.partitions)
            self._round_robin += 1
            return p
        return zlib.crc32(key) % len(self.partitions)


class KafkaLog:
    """The simulator's Log interface over a real broker."""

    def __init__(self, broker: Broker) -> None:
        self.broker = broker
        self._topics: dict[str, KafkaTopic] = {}
        # Only deletions made through this adapter are journaled. A broker does not
        # report who moved a log start offset; on a cluster we don't control, a
        # PipelineView answers "unknown" here and C8 reports UNVERIFIED.
        self.deletions: list[Deletion] = []

    def create_topic(self, name: str, partitions: int = 1, retention_ms: int | None = None) -> KafkaTopic:
        if name in self._topics:
            raise ValueError(f"topic {name} exists")
        # None means what it means in the simulator: keep everything. A broker's default (7 days)
        # would delete the tasks' records, whose timestamps start at a fixed date in the past.
        config = {"retention.ms": "-1" if retention_ms is None else str(retention_ms)}
        _wait(self.broker.admin.create_topics([NewTopic(self.broker.physical(name), partitions, 1, config=config)]))
        t = self._topics[name] = KafkaTopic(self, name, partitions, retention_ms)
        return t

    def topic(self, name: str) -> KafkaTopic:
        try:
            return self._topics[name]
        except KeyError:
            raise UnknownTopic(name) from None

    def topics(self) -> list[str]:
        return sorted(self._topics)

    def partition(self, topic: str, partition: int) -> KafkaPartition:
        parts = self.topic(topic).partitions
        if not 0 <= partition < len(parts):
            raise IndexError(f"{topic} has no partition {partition}")
        return parts[partition]

    # ---- data ----

    def append(self, topic: str, key: bytes | None, value: bytes | None, *, timestamp: int,
               headers: Iterable[tuple[str, bytes]] = (), partition: int | None = None) -> Record:
        t = self.topic(topic)
        p = t.partition_for(key) if partition is None else partition
        if not 0 <= p < len(t.partitions):
            raise IndexError(f"{topic} has no partition {p}")
        hdrs = list(headers)
        got: list[Any] = []
        self.broker.producer.produce(self.broker.physical(topic), key=key, value=value, partition=p,
                                     timestamp=timestamp, headers=hdrs,
                                     on_delivery=lambda err, msg: got.append((err, msg)))
        self.broker.producer.flush(TIMEOUT_S)
        if not got:
            raise BrokerError(f"no delivery report for {topic}-{p}")
        err, msg = got[0]
        if err is not None:
            raise BrokerError(f"produce to {topic}-{p} failed: {err}")
        return Record(topic, p, msg.offset(), key, value, tuple(hdrs), timestamp)

    def read(self, topic: str, partition: int, from_offset: int, max_records: int = 100) -> list[Record]:
        part = self.partition(topic, partition)
        lo, hi = part._wm()
        if from_offset < lo or from_offset > hi:
            raise OffsetOutOfRange(f"{topic}-{partition}: offset {from_offset} outside [{lo}, {hi}]")
        if from_offset == hi or max_records <= 0:
            return []
        r = self.broker.reader
        r.assign([TopicPartition(self.broker.physical(topic), partition, from_offset)])
        out: list[Record] = []
        want = min(max_records, hi - from_offset)
        while len(out) < want:
            msgs = r.consume(num_messages=want - len(out), timeout=TIMEOUT_S)
            if not msgs:
                raise BrokerError(f"timed out reading {topic}-{partition} at {from_offset + len(out)}")
            for m in msgs:
                if m.error():
                    if m.error().code() == m.error()._PARTITION_EOF:
                        want = len(out)
                        break
                    raise BrokerError(str(m.error()))
                ts = m.timestamp()[1]
                out.append(Record(topic, m.partition(), m.offset(), m.key(), m.value(),
                                  tuple(m.headers() or ()), ts))
        r.unassign()
        return out[:max_records]

    def start_offset(self, topic: str, partition: int) -> int:
        return self.partition(topic, partition).log_start_offset

    def end_offset(self, topic: str, partition: int) -> int:
        return self.partition(topic, partition).end_offset

    def delete_records(self, topic: str, partition: int, before_offset: int, *, cause: str = "admin") -> int:
        part = self.partition(topic, partition)
        lo, hi = part._wm()
        target = min(max(before_offset, lo), hi)
        if target == lo:
            return 0
        tp = TopicPartition(self.broker.physical(topic), partition, target)
        res = _wait(self.broker.admin.delete_records([tp]))[0]
        if getattr(res, "error", None):
            raise BrokerError(f"delete_records on {topic}-{partition}: {res.error}")
        dropped = part.log_start_offset - lo
        if dropped:
            self.deletions.append(Deletion(topic, partition, target, dropped, cause))
        return dropped

    def apply_retention(self, now: int) -> int:
        """Expire, as of the simulator's clock, what retention would have. A broker expires
        segments on its own timer and wall clock, so a task that needs expiry at a set moment
        (T8) gets the same effect through DeleteRecords, journaled as retention, as the
        simulator does: every record older than the cutoff, per partition."""
        dropped = 0
        for t in self._topics.values():
            if t.retention_ms is None:
                continue
            cutoff = now - t.retention_ms
            for part in t.partitions:
                dropped += self.delete_records(t.name, part.index, part.offset_for_timestamp(cutoff),
                                               cause="retention")
        return dropped

    def add_partitions(self, name: str, total: int) -> None:
        """Kafka's CreatePartitions. Consumers notice at their next metadata refresh."""
        topic = self.topic(name)
        if total <= len(topic.partitions):
            raise ValueError(f"{name} has {len(topic.partitions)} partitions; it can only grow")
        physical = self.broker.physical(name)
        _wait(self.broker.admin.create_partitions([NewPartitions(physical, total)]))
        # Each client keeps its own metadata: until it refreshes, producing to a new partition
        # or reading its watermarks fails with "Unknown partition" (found by the fidelity suite
        # on T7). Wait until the producer and the reader both see the new count.
        import time
        deadline = time.monotonic() + TIMEOUT_S
        for client in (self.broker.producer, self.broker.reader):
            while len(client.list_topics(physical, timeout=TIMEOUT_S).topics[physical].partitions) < total:
                if time.monotonic() > deadline:
                    raise BrokerError(f"a client never saw {name} grow to {total} partitions")
                time.sleep(0.05)
        topic.partitions += [KafkaPartition(self, name, i) for i in range(len(topic.partitions), total)]

    def fingerprint(self, topics: Iterable[str] | None = None) -> str:
        h = hashlib.sha256()
        for name in sorted(topics if topics is not None else self._topics):
            t = self.topic(name)
            h.update(f"T{name}|{len(t.partitions)}\n".encode())
            for part in t.partitions:
                h.update(f"P{part.index}|{part.log_start_offset}|{part.end_offset}\n".encode())
                for r in part.records():
                    h.update(repr((r.offset, r.key, r.value, r.headers, r.timestamp)).encode())
        return h.hexdigest()


class BrokerOffsets(MutableMapping):
    """A consumer group's committed offsets, stored by the broker's group coordinator."""

    def __init__(self, broker: Broker, group_id: str) -> None:
        self.broker, self.group_id = broker, group_id

    def _fetch(self) -> dict[tuple[str, int], int]:
        req = ConsumerGroupTopicPartitions(self.broker.physical(self.group_id))
        res = _wait(self.broker.admin.list_consumer_group_offsets([req]))[0]
        out = {}
        for tp in res.topic_partitions or []:
            if tp.error:
                raise BrokerError(f"reading offsets of {self.group_id}: {tp.error}")
            if tp.offset >= 0:
                out[(self.broker.logical(tp.topic), tp.partition)] = tp.offset
        return out

    def __getitem__(self, tp: tuple[str, int]) -> int:
        return self._fetch()[tp]

    def __setitem__(self, tp: tuple[str, int], offset: int) -> None:
        req = ConsumerGroupTopicPartitions(self.broker.physical(self.group_id),
                                           [TopicPartition(self.broker.physical(tp[0]), tp[1], offset)])
        res = _wait(self.broker.admin.alter_consumer_group_offsets([req]))[0]
        for part in res.topic_partitions or []:
            if part.error:  # the request "succeeded"; the commit did not
                raise BrokerError(f"commit {tp[0]}-{tp[1]}={offset} refused: {part.error.name()}")

    def __delitem__(self, tp: tuple[str, int]) -> None:
        raise BrokerError("committed offsets are not deleted, only moved")

    def __iter__(self) -> Iterator[tuple[str, int]]:
        return iter(self._fetch())

    def __len__(self) -> int:
        return len(self._fetch())

    def items(self):  # one round trip instead of one per key
        return self._fetch().items()

    def get(self, tp: tuple[str, int], default: Any = None) -> Any:
        return self._fetch().get(tp, default)

    def __contains__(self, tp: object) -> bool:
        return tp in self._fetch()


class KafkaGroup(ConsumerGroup):
    """The simulator's ConsumerGroup, with committed offsets kept by the broker."""

    def __init__(self, broker: Broker, group_id: str) -> None:
        super().__init__(group_id)
        self.committed = BrokerOffsets(broker, group_id)  # type: ignore[assignment]
