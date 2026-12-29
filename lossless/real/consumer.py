"""The consumer runtime on a real consumer group: the second half of the fidelity suite.

`RealConsumer` is a drop-in for lossless.sim.consumer.Consumer (same methods,
same state names, same log lines), but membership, partition assignment,
rebalances and committed offsets are the broker's, through librdkafka's group
protocol. Its processing rules are the simulator's, made real:

- commit after processing: positions are committed synchronously at the end of
  each poll, so a crash before that redelivers the batch (at-least-once);
- a handler error parks its partition at the failing record (seek back to it),
  so the next poll retries it: head-of-line blocking by a poison pill;
- a SimulatedCrash closes the consumer without committing, like a killed process;
- a handler_factory rebuilds the handler on every start, as a restart would.

`RealGroup` reads members from the broker. Its `join`/`leave`, which the
verifier uses to force rebalances during the soak, start and stop a real
second member in the group (a probe that polls in a background thread and
never commits). In the simulator that step was equivalent to the restart
before it; here it is a genuine rebalance.
"""

from __future__ import annotations

import threading
import time
from typing import Any, Callable, Literal

from confluent_kafka import Consumer as KConsumer
from confluent_kafka import KafkaError, TopicPartition

from lossless.real.broker import TIMEOUT_S, Broker, BrokerError, KafkaGroup, KafkaLog, _wait
from lossless.sim.consumer import ConsumerNotRunning, EffectSink, Handler, PollResult, SimulatedCrash, evicted
from lossless.sim.log import Record

JOIN_WAIT_S = 20.0
POLL_TIMEOUT_S = 0.02  # per consume() call; it returns early only when the batch is full
IDLE_TIMEOUT_S = 0.05
POLL_DEADLINE_S = 10.0  # a poll that cannot get records the broker already has is a fault


def _client(broker: Broker, group: str, member: str, reset: str) -> KConsumer:
    return KConsumer({
        "bootstrap.servers": broker.bootstrap, "group.id": broker.physical(group), "client.id": member,
        "enable.auto.commit": False, "enable.auto.offset.store": False, "auto.offset.reset": reset,
        "fetch.wait.max.ms": 10, "session.timeout.ms": 10_000, "heartbeat.interval.ms": 1_000,
        "partition.assignment.strategy": "range",  # the simulator's assignor
        "topic.metadata.refresh.interval.ms": 1_000,  # notice a topic that grew (T7) within a second
    })


class RealGroup(KafkaGroup):
    """A consumer group whose members, offsets and rebalances are the broker's."""

    def __init__(self, broker: Broker, group_id: str, topics: list[str]) -> None:
        super().__init__(broker, group_id)
        self._broker, self._topics = broker, topics
        self._probes: dict[str, tuple[KConsumer, threading.Event, threading.Thread]] = {}

    @property  # type: ignore[override]
    def members(self) -> set[str]:
        res = _wait(self._broker.admin.describe_consumer_groups([self._broker.physical(self.group_id)]))[0]
        return {m.client_id for m in res.members}

    @members.setter
    def members(self, value: set[str]) -> None:
        pass  # membership is the broker's; ConsumerGroup.__init__ assigns an empty set

    def join(self, member_id: str) -> None:
        """Start a real member that holds its share of partitions until leave()."""
        if member_id in self._probes:
            return
        c = _client(self._broker, self.group_id, member_id, "earliest")
        c.subscribe([self._broker.physical(t) for t in self._topics])
        stop = threading.Event()

        def run() -> None:
            while not stop.is_set():
                c.poll(0.1)  # stays in the group; fetched records are never processed or committed

        th = threading.Thread(target=run, name=f"probe-{member_id}", daemon=True)
        th.start()
        self._probes[member_id] = (c, stop, th)
        self.generation += 1

    def leave(self, member_id: str) -> None:
        probe = self._probes.pop(member_id, None)
        if probe is None:
            return
        c, stop, th = probe
        stop.set()
        th.join(5)
        c.close()
        self.generation += 1


class RealConsumer:
    def __init__(self, member_id: str, group: RealGroup, log: KafkaLog, topics: list[str],
                 handler: Handler, sink: EffectSink, *, max_poll_records: int = 50,
                 commit_mode: Literal["after", "before"] = "after",
                 auto_offset_reset: Literal["earliest", "latest"] = "earliest",
                 handler_factory: Callable[[], Handler] | None = None) -> None:
        self.member_id, self.group, self.log, self.topics = member_id, group, log, topics
        self.handler, self.handler_factory, self.sink = handler, handler_factory, sink
        self.max_poll_records, self.commit_mode, self.auto_offset_reset = max_poll_records, commit_mode, auto_offset_reset
        self.state: Literal["stopped", "running", "crashed"] = "stopped"
        self.logs: list[str] = []
        self.max_poll_interval_ms: int | None = None  # in simulated time, as the simulator's consumer
        self._c: KConsumer | None = None
        self._partitions_seen = 0
        self._broker = log.broker

    # ---- lifecycle ----

    def _close_handler(self) -> None:
        close = getattr(self.handler, "close", None)
        if callable(close):
            close()

    def start(self) -> None:
        if self.handler_factory is not None:
            self._close_handler()
            try:
                self.handler = self.handler_factory()
            except Exception as exc:  # noqa: BLE001 - a broken deploy
                self.state = "crashed"
                self.logs.append(f"{self.member_id}: FAILED TO START ({type(exc).__name__}: {exc})")
                return
        self._c = _client(self._broker, self.group.group_id, self.member_id, self.auto_offset_reset)
        self._c.subscribe([self._broker.physical(t) for t in self.topics])
        self.state = "running"
        self.logs.append(f"{self.member_id}: started")
        self._await_assignment()
        self._partitions_seen = self._partition_count()

    def _partition_count(self) -> int:
        return sum(len(self.log.topic(t).partitions) for t in self.topics)

    def _await_resize(self) -> None:
        """The simulator assigns a topic's new partitions at the next poll. A real member learns
        of them at its next metadata refresh and then rebalances: wait for that here, so the
        next poll covers them too. Records fetched meanwhile are put back."""
        assert self._c is not None
        total = self._partition_count()
        if total <= self._partitions_seen:
            return
        before = {(p.topic, p.partition) for p in self._c.assignment()}
        deadline = time.monotonic() + JOIN_WAIT_S
        while time.monotonic() < deadline:
            msg = self._c.poll(0.1)
            if msg is not None and not msg.error():
                self._seek(msg.topic(), msg.partition(), msg.offset())
            if {(p.topic, p.partition) for p in self._c.assignment()} - before:
                break
        else:
            self.logs.append(f"{self.member_id}: WARN no rebalance after the topic grew to {total} partitions")
        self._partitions_seen = total

    def _await_assignment(self) -> None:
        """Join the group before returning, as a started service would: the first poll should
        find partitions, not a rebalance in progress. Records fetched meanwhile are put back."""
        assert self._c is not None
        deadline = time.monotonic() + JOIN_WAIT_S
        while not self._c.assignment() and time.monotonic() < deadline:
            msg = self._c.poll(0.1)
            if msg is not None and not msg.error():
                self._c.seek(TopicPartition(msg.topic(), msg.partition(), msg.offset()))
                break
        if not self._c.assignment():
            self.logs.append(f"{self.member_id}: WARN no partitions assigned after {JOIN_WAIT_S}s")

    def _close(self) -> None:
        if self._c is not None:
            self._c.close()  # leaves the group; with auto-commit off, commits nothing
            self._c = None

    def stop(self) -> None:
        if self.handler_factory is not None:
            self._close_handler()
        self._close()
        self.state = "stopped"
        self.logs.append(f"{self.member_id}: stopped")

    def restart(self) -> None:
        if self.state == "running":
            self.stop()
        self.start()

    def _crash(self, why: str) -> None:
        if self.handler_factory is not None:
            self._close_handler()
        self._close()
        self.state = "crashed"
        self.logs.append(f"{self.member_id}: CRASHED ({why})")

    def assigned(self) -> list[tuple[str, int]]:
        if self._c is None:
            return []
        return sorted((self._broker.logical(tp.topic), tp.partition) for tp in self._c.assignment())

    # ---- polling ----

    def _targets(self) -> dict[tuple[str, int], tuple[int, int]]:
        """For each assigned partition, [start, stop): where this poll begins and the most it may
        read, exactly as the simulator's poll decides it: up to max_poll_records per partition,
        bounded by the log end as it is now. A real poll then reads until it gets there, so a
        poll means the same thing on both (no "whatever arrived in the last 200 ms")."""
        assert self._c is not None
        c, b = self._c, self._broker
        assignment = c.assignment()
        if not assignment:
            return {}
        positions = {(p.topic, p.partition): p.offset for p in c.position(assignment)}
        unknown = [TopicPartition(t, p) for (t, p), o in positions.items() if o < 0]
        committed = {}
        if unknown:  # nothing fetched yet on these: start where the group committed
            committed = {(p.topic, p.partition): p.offset for p in c.committed(unknown, timeout=TIMEOUT_S)}
        out = {}
        for (topic, part), pos in sorted(positions.items()):
            low, high = c.get_watermark_offsets(TopicPartition(topic, part), timeout=TIMEOUT_S, cached=False)
            start = pos if pos >= 0 else committed.get((topic, part), -1)
            if start < 0:
                start = low if self.auto_offset_reset == "earliest" else high
            elif start < low or start > high:
                new = low if self.auto_offset_reset == "earliest" else high
                self.logs.append(f"{self.member_id}: WARN offset {start} out of range on "
                                 f"{b.logical(topic)}-{part}, resetting to {self.auto_offset_reset} ({new})")
                start = new
                c.seek(TopicPartition(topic, part, start))
            out[(topic, part)] = (start, min(start + self.max_poll_records, high))
        return out

    def _fetch(self, targets: dict[tuple[str, int], tuple[int, int]]) -> dict[tuple[str, int], list[Any]]:
        """Read each partition's [start, stop) from the broker. Anything fetched beyond it is put
        back (seek), so the next poll starts exactly where this one's share ends."""
        assert self._c is not None
        c = self._c
        todo = {tp: span for tp, span in targets.items() if span[1] > span[0]}
        got: dict[tuple[str, int], list[Any]] = {tp: [] for tp in todo}
        put_back: dict[tuple[str, int], int] = {}
        deadline = time.monotonic() + POLL_DEADLINE_S
        served = False  # librdkafka applies rebalances only inside consume(): call it every poll
        while (todo or not served) and time.monotonic() < deadline:
            msgs = c.consume(num_messages=self.max_poll_records * max(1, len(todo)),
                             timeout=POLL_TIMEOUT_S if todo else IDLE_TIMEOUT_S)
            served = True
            if not msgs:
                held = {(p.topic, p.partition) for p in c.assignment()}
                todo = {tp: span for tp, span in todo.items() if tp in held}  # lost in a rebalance
                continue
            for m in msgs:
                if m.error():
                    if m.error().code() != KafkaError._PARTITION_EOF:
                        self.logs.append(f"{self.member_id}: WARN {m.error()}")
                    continue
                ptp = (m.topic(), m.partition())
                span = todo.get(ptp)
                if span is None or m.offset() >= span[1]:  # beyond this poll's share: the next poll's
                    put_back.setdefault(ptp, m.offset())
                    continue
                got[ptp].append(m)
                if m.offset() + 1 >= span[1]:
                    del todo[ptp]
        if todo:
            self.logs.append(f"{self.member_id}: WARN the broker did not deliver {sorted(todo)} "
                             f"within {POLL_DEADLINE_S}s")
        for (topic, part), offset in put_back.items():
            self._seek(topic, part, offset)
        return got

    def _seek(self, topic: str, part: int, offset: int) -> None:
        try:
            self._c.seek(TopicPartition(topic, part, offset))  # type: ignore[union-attr]
        except Exception:  # noqa: BLE001 - no longer assigned: the next owner starts from the commit
            pass

    def _commit(self, topic: str, part: int, offset: int) -> None:
        try:
            self._c.commit(offsets=[TopicPartition(topic, part, offset)], asynchronous=False)  # type: ignore[union-attr]
        except Exception as exc:  # noqa: BLE001 - a rebalance mid-batch: the work is redelivered
            self.logs.append(f"{self.member_id}: WARN commit failed ({exc}); the batch will be redelivered")

    def poll_once(self, *, crash_after: int | None = None) -> PollResult:
        """One poll, in the simulator's order: partition by partition (sorted), each one's batch
        handled in offset order and committed before ("before") or after ("after") handling it."""
        if self.state != "running" or self._c is None:
            raise ConsumerNotRunning(f"{self.member_id} is {self.state}")
        b = self._broker
        result = PollResult()
        begin = getattr(self.sink, "begin", None)
        started = getattr(self.sink, "now", None)
        self._await_resize()
        batches = self._fetch(self._targets())
        order = sorted(batches, key=lambda tp: (b.logical(tp[0]), tp[1]))
        for i, ptp in enumerate(order):
            batch = batches[ptp]
            if not batch:
                continue
            topic, part = ptp
            tp = (b.logical(topic), part)
            if self.commit_mode == "before":
                self._commit(topic, part, batch[-1].offset() + 1)
            position = batch[0].offset()
            for m in batch:
                record = Record(tp[0], tp[1], m.offset(), m.key(), m.value(), tuple(m.headers() or ()),
                                m.timestamp()[1])
                if crash_after is not None and result.processed >= crash_after:
                    self._crash(f"injected after {result.processed} records")
                    raise SimulatedCrash(self.member_id)
                if begin is not None:
                    begin(record)
                try:
                    self.handler(record, self.sink)
                except SimulatedCrash:
                    self._crash(f"inside the handler at {tp[0]}-{tp[1]} offset={record.offset}")
                    raise
                except Exception as exc:  # noqa: BLE001 - any handler error blocks the partition
                    msg = f"{type(exc).__name__}: {exc}"
                    self.logs.append(f"{self.member_id}: ERROR unprocessable record at "
                                     f"{tp[0]}-{tp[1]} offset={record.offset}: {msg}")
                    result.failures.append((tp, record.offset, msg))
                    break
                position = record.offset + 1
                result.processed += 1
            if position <= batch[-1].offset():
                self._seek(topic, part, position)  # the rest of the batch is fetched again next poll
            if self.commit_mode == "after":  # as the simulator: even when the first record failed
                if evicted(self, started):  # rejoin: this and the rest start again from their commits
                    self._seek(topic, part, batch[0].offset())
                    for rest in order[i + 1:]:
                        if batches[rest]:
                            self._seek(rest[0], rest[1], batches[rest][0].offset())
                    return result
                self._commit(topic, part, position)
        return result

    def run(self, polls: int) -> PollResult:
        total = PollResult()
        for _ in range(polls):
            r = self.poll_once()
            total.processed += r.processed
            total.failures.extend(r.failures)
        return total
