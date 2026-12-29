"""One pipeline: the log, the consumer and its group, the sink, the DLQ and the registry.

Tasks (build step 4) construct a World. The agent's tools (step 8) act on it,
and the verifier reads it only through `lossless.verify.view.SimView`.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field

from lossless.sim.consumer import Consumer
from lossless.sim.context import HandlerContext
from lossless.sim.group import ConsumerGroup, TopicPartition
from lossless.sim.log import Log
from lossless.sim.producer import Clock
from lossless.sim.schema import SchemaRegistry
from lossless.sim.store import SinkStore


@dataclass
class World:
    log: Log
    clock: Clock
    group: ConsumerGroup
    consumer: Consumer
    store: SinkStore
    ctx: HandlerContext
    source_topics: list[str]
    dlq_topic: str | None = None
    registry: SchemaRegistry | None = None
    files: dict[str, str] = field(default_factory=dict)  # the task's virtual files

    def lag(self) -> dict[TopicPartition, int]:
        out: dict[TopicPartition, int] = {}
        for t in self.source_topics:
            for p, n in self.group.lag(self.log, t).items():
                out[(t, p)] = n
        return out

    def total_lag(self) -> int:
        return sum(self.lag().values())

    def drain(self, max_polls: int, stall_polls: int | None = None) -> int:
        """Poll until the lag is zero or the budget runs out, or, with `stall_polls`, until the
        committed offsets have not moved for that many polls. Returns the polls used."""
        last, still = None, 0
        for i in range(max_polls):
            if self.total_lag() == 0:
                return i
            self.consumer.poll_once()
            if stall_polls is not None:
                now = sorted(self.group.committed.items())
                still = still + 1 if now == last else 0
                last = now
                if still >= stall_polls:
                    return i + 1
        return max_polls

    def file_digest(self, path: str) -> str | None:
        text = self.files.get(path)
        return hashlib.sha256(text.encode()).hexdigest() if text is not None else None
