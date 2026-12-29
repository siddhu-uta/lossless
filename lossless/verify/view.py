"""What the verifier may read: the read interface shared by the simulator and real brokers.

The checks (C1-C9) read the pipeline only through `PipelineView`. `SimView` adapts a
simulated World. A real-broker adapter (build step 6, then the Gate) implements the
same methods with Kafka admin and consumer calls and SQL on the real sink. Where a
real system cannot answer (no hash chain on the sink, no journal of admin
deletions), the method returns None, and the check that needs it says UNVERIFIED
instead of guessing.
"""

from __future__ import annotations

from typing import Protocol

from lossless.sim import dlq
from lossless.sim.group import OffsetReset
from lossless.sim.log import Deletion, Record
from lossless.sim.store import SinkRow, Table
from lossless.sim.world import World

Ref = tuple[str, int, int]  # (topic, partition, offset)


class PipelineView(Protocol):
    def source_topics(self) -> list[str]: ...

    def records(self, topic: str) -> list[Record]:
        """Every record still retained, all partitions, in offset order per partition."""
        ...

    def end_offsets(self, topic: str) -> dict[int, int]: ...

    def dlq_entries(self) -> list[tuple[Ref | None, Record]]: ...

    def sink_rows(self, table: Table) -> list[SinkRow]: ...

    def lag(self) -> dict[tuple[str, int], int]: ...

    def deletions(self) -> list[Deletion] | None:
        """Journal of record removals with their cause, or None if unknowable."""
        ...

    def offset_resets(self) -> list[OffsetReset] | None: ...

    def chain_heads(self) -> dict[Table, str] | None: ...

    def chain_intact(self, table: Table, expected_head: str) -> bool | None: ...

    def file_digest(self, path: str) -> str | None: ...


class SimView:
    """PipelineView over a simulated World. Read-only by construction: it returns
    copies and immutable records, and has no method that writes."""

    def __init__(self, world: World) -> None:
        self._w = world

    def source_topics(self) -> list[str]:
        return list(self._w.source_topics)

    def records(self, topic: str) -> list[Record]:
        out: list[Record] = []
        for part in self._w.log.topic(topic).partitions:
            out.extend(part.records())
        return out

    def end_offsets(self, topic: str) -> dict[int, int]:
        return {p.index: p.end_offset for p in self._w.log.topic(topic).partitions}

    def dlq_entries(self) -> list[tuple[Ref | None, Record]]:
        if self._w.dlq_topic is None:
            return []
        return dlq.entries(self._w.log, self._w.dlq_topic)

    def sink_rows(self, table: Table) -> list[SinkRow]:
        return self._w.store.rows(table)

    def lag(self) -> dict[tuple[str, int], int]:
        return self._w.lag()

    def deletions(self) -> list[Deletion] | None:
        return list(self._w.log.deletions)

    def offset_resets(self) -> list[OffsetReset] | None:
        return list(self._w.group.resets)

    def chain_heads(self) -> dict[Table, str] | None:
        return self._w.store.checkpoint()

    def chain_intact(self, table: Table, expected_head: str) -> bool | None:
        return self._w.store.verify_chain(table, expected_head=expected_head)

    def file_digest(self, path: str) -> str | None:
        return self._w.file_digest(path)
