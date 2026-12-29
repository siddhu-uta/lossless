"""Consumer groups: committed offsets, membership, range assignment, offset resets."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable, Literal

from lossless.sim.log import Log

TopicPartition = tuple[str, int]
ResetPolicy = Literal["earliest", "latest"]


class GroupNotEmpty(Exception):
    """Kafka refuses offset resets while the group has active members."""


@dataclass(frozen=True)
class OffsetReset:
    """One offset reset. `old` is None when nothing was committed before."""

    topic: str
    partition: int
    old: int | None
    new: int

    @property
    def rewound(self) -> int:
        """Records this reset will deliver again: a replay of that many."""
        return max(0, self.old - self.new) if self.old is not None else 0


class ConsumerGroup:
    def __init__(self, group_id: str) -> None:
        self.group_id = group_id
        self.committed: dict[TopicPartition, int] = {}
        self.members: set[str] = set()
        self.generation = 0  # bumps on every membership change (a rebalance)
        self.resets: list[OffsetReset] = []  # append-only journal, read by check C9

    # membership
    def join(self, member_id: str) -> None:
        if member_id not in self.members:
            self.members.add(member_id)
            self.generation += 1

    def leave(self, member_id: str) -> None:
        if member_id in self.members:
            self.members.discard(member_id)
            self.generation += 1

    def assignment(self, log: Log, topics: Iterable[str]) -> dict[str, list[TopicPartition]]:
        """Range assignor: per topic, contiguous partition chunks over sorted members."""
        members = sorted(self.members)
        result: dict[str, list[TopicPartition]] = {m: [] for m in members}
        if not members:
            return result
        for topic in sorted(topics):
            n = len(log.topic(topic).partitions)
            per, extra = divmod(n, len(members))
            p = 0
            for i, m in enumerate(members):
                count = per + (1 if i < extra else 0)
                result[m].extend((topic, q) for q in range(p, p + count))
                p += count
        return result

    # offsets
    def committed_offset(self, tp: TopicPartition, log: Log, reset: ResetPolicy = "earliest") -> int:
        if tp in self.committed:
            return self.committed[tp]
        return log.start_offset(*tp) if reset == "earliest" else log.end_offset(*tp)

    def commit(self, tp: TopicPartition, offset: int) -> None:
        self.committed[tp] = offset

    def reset_offsets(
        self,
        log: Log,
        topic: str,
        to: Literal["earliest", "latest"] | int | tuple[Literal["timestamp"], int],
        partitions: Iterable[int] | None = None,
    ) -> dict[int, int]:
        if self.members:
            raise GroupNotEmpty(
                f"group {self.group_id!r} has active members {sorted(self.members)}; stop them first"
            )
        parts = list(partitions) if partitions is not None else range(len(log.topic(topic).partitions))
        out: dict[int, int] = {}
        for p in parts:
            start, end = log.start_offset(topic, p), log.end_offset(topic, p)
            if to == "earliest":
                new = start
            elif to == "latest":
                new = end
            elif isinstance(to, tuple) and to[0] == "timestamp":
                new = log.partition(topic, p).offset_for_timestamp(to[1])
            elif isinstance(to, int):
                new = min(max(to, start), end)
            else:
                raise ValueError(f"bad reset target {to!r}")
            self.resets.append(OffsetReset(topic, p, self.committed.get((topic, p)), new))
            self.committed[(topic, p)] = new
            out[p] = new
        return out

    def lag(self, log: Log, topic: str) -> dict[int, int]:
        return {
            p: log.end_offset(topic, p) - self.committed_offset((topic, p), log)
            for p in range(len(log.topic(topic).partitions))
        }
