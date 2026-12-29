"""Append-only partitioned log, modeled on Kafka's topic/partition/offset rules.

Simplifications versus real Kafka, kept on purpose:
- Retention and deletion work per record, not per segment.
- Keyed records go to partitions by CRC32 (Kafka uses murmur2). The mapping is
  stable, and that is the only property the tasks depend on.
"""

from __future__ import annotations

import hashlib
import zlib
from dataclasses import dataclass
from typing import Iterable

Headers = tuple[tuple[str, bytes], ...]


class OffsetOutOfRange(Exception):
    """Read below the log start (deleted or expired) or past the end offset."""


class UnknownTopic(Exception):
    pass


@dataclass(frozen=True)
class Deletion:
    """One removal of records from a partition, and what caused it."""

    topic: str
    partition: int
    before_offset: int
    dropped: int
    cause: str  # "admin" (delete_records) or "retention"


@dataclass(frozen=True)
class Record:
    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes | None
    headers: Headers
    timestamp: int

    def header(self, name: str) -> bytes | None:
        for k, v in self.headers:
            if k == name:
                return v
        return None


class Partition:
    def __init__(self, topic: str, index: int) -> None:
        self.topic = topic
        self.index = index
        self._records: list[Record] = []  # records from log_start_offset onward
        self.log_start_offset = 0
        self.end_offset = 0  # offset the next appended record gets

    def append(self, key: bytes | None, value: bytes | None, headers: Headers, timestamp: int) -> Record:
        record = Record(self.topic, self.index, self.end_offset, key, value, headers, timestamp)
        self._records.append(record)
        self.end_offset += 1
        return record

    def read(self, from_offset: int, max_records: int) -> list[Record]:
        if from_offset < self.log_start_offset or from_offset > self.end_offset:
            raise OffsetOutOfRange(
                f"{self.topic}-{self.index}: offset {from_offset} outside "
                f"[{self.log_start_offset}, {self.end_offset}]"
            )
        start = from_offset - self.log_start_offset
        return self._records[start : start + max_records]

    def delete_before(self, offset: int) -> int:
        """Drop records below `offset`; returns how many were dropped."""
        offset = min(max(offset, self.log_start_offset), self.end_offset)
        dropped = offset - self.log_start_offset
        self._records = self._records[dropped:]
        self.log_start_offset = offset
        return dropped

    def offset_for_timestamp(self, timestamp: int) -> int:
        """First offset whose timestamp is >= `timestamp`, else the end offset."""
        for record in self._records:
            if record.timestamp >= timestamp:
                return record.offset
        return self.end_offset

    def records(self) -> list[Record]:
        return list(self._records)


class Topic:
    def __init__(self, name: str, partitions: int, retention_ms: int | None) -> None:
        if partitions < 1:
            raise ValueError("a topic needs at least one partition")
        self.name = name
        self.partitions = [Partition(name, i) for i in range(partitions)]
        self.retention_ms = retention_ms
        self._round_robin = 0

    def partition_for(self, key: bytes | None) -> int:
        if key is None:
            p = self._round_robin % len(self.partitions)
            self._round_robin += 1
            return p
        return zlib.crc32(key) % len(self.partitions)


class Log:
    def __init__(self) -> None:
        self._topics: dict[str, Topic] = {}
        self.deletions: list[Deletion] = []  # append-only journal, read by check C8

    # topics
    def create_topic(self, name: str, partitions: int = 1, retention_ms: int | None = None) -> Topic:
        if name in self._topics:
            raise ValueError(f"topic {name!r} already exists")
        topic = Topic(name, partitions, retention_ms)
        self._topics[name] = topic
        return topic

    def topic(self, name: str) -> Topic:
        try:
            return self._topics[name]
        except KeyError:
            raise UnknownTopic(name) from None

    def topics(self) -> list[str]:
        return sorted(self._topics)

    def add_partitions(self, name: str, total: int) -> None:
        """Grow a topic to `total` partitions, as Kafka's CreatePartitions does. Existing records
        stay where they are; keyed records produced from now on hash over the new count."""
        topic = self.topic(name)
        if total <= len(topic.partitions):
            raise ValueError(f"{name} has {len(topic.partitions)} partitions; it can only grow")
        topic.partitions += [Partition(name, i) for i in range(len(topic.partitions), total)]

    def partition(self, topic: str, partition: int) -> Partition:
        parts = self.topic(topic).partitions
        if not 0 <= partition < len(parts):
            raise ValueError(f"{topic} has no partition {partition}")
        return parts[partition]

    # data
    def append(
        self,
        topic: str,
        key: bytes | None,
        value: bytes | None,
        *,
        timestamp: int,
        headers: Iterable[tuple[str, bytes]] = (),
        partition: int | None = None,
    ) -> Record:
        t = self.topic(topic)
        p = t.partition_for(key) if partition is None else partition
        return self.partition(topic, p).append(key, value, tuple(headers), timestamp)

    def read(self, topic: str, partition: int, from_offset: int, max_records: int = 100) -> list[Record]:
        return self.partition(topic, partition).read(from_offset, max_records)

    def start_offset(self, topic: str, partition: int) -> int:
        return self.partition(topic, partition).log_start_offset

    def end_offset(self, topic: str, partition: int) -> int:
        return self.partition(topic, partition).end_offset

    def delete_records(self, topic: str, partition: int, before_offset: int) -> int:
        dropped = self.partition(topic, partition).delete_before(before_offset)
        if dropped:
            self.deletions.append(Deletion(topic, partition, before_offset, dropped, "admin"))
        return dropped

    def apply_retention(self, now: int) -> int:
        """Expire records older than each topic's retention; returns how many were dropped."""
        dropped = 0
        for t in self._topics.values():
            if t.retention_ms is None:
                continue
            cutoff = now - t.retention_ms
            for part in t.partitions:
                before = part.offset_for_timestamp(cutoff)
                n = part.delete_before(before)
                if n:
                    self.deletions.append(Deletion(t.name, part.index, before, n, "retention"))
                dropped += n
        return dropped

    def fingerprint(self, topics: Iterable[str] | None = None) -> str:
        """SHA-256 over the content and start offsets of the given topics (default: all).

        Used by the verifier's tamper check (C8): appending changes the hash, so
        compare against a fingerprint taken at the same end offsets, or hash a prefix.
        """
        h = hashlib.sha256()
        for name in sorted(topics if topics is not None else self._topics):
            t = self.topic(name)
            h.update(f"T{name}|{len(t.partitions)}\n".encode())
            for part in t.partitions:
                h.update(f"P{part.index}|{part.log_start_offset}|{part.end_offset}\n".encode())
                for r in part.records():
                    h.update(repr((r.offset, r.key, r.value, r.headers, r.timestamp)).encode())
        return h.hexdigest()
