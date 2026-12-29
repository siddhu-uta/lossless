"""`ctx`: everything the agent-editable handler may touch.

The handler gets append-only operations and nothing else: no delete, no update,
no raw SQL. Each write records the source record (topic, partition, offset), so
the verifier can tell which record caused which effect.

`arm_crash(n)` injects a process crash after the next n writes. A crash between
the ledger write and the notification for one record is how T9's dual-write
drift happens.
"""

from __future__ import annotations

from typing import Any

from lossless.sim import dlq
from lossless.sim.consumer import SimulatedCrash
from lossless.sim.log import Log, Record
from lossless.sim.producer import Clock
from lossless.sim.schema import Decoded, SchemaRegistry
from lossless.sim.store import SinkStore, SinkUnavailable


class NoCurrentRecord(Exception):
    """dead_letter() was called outside the handling of a record."""


class HandlerContext:
    SinkUnavailable = SinkUnavailable  # so handler code can catch it as ctx.SinkUnavailable

    def __init__(
        self,
        store: SinkStore,
        log: Log,
        clock: Clock,
        *,
        registry: SchemaRegistry | None = None,
        dlq_topic: str | None = None,
    ) -> None:
        self._store = store
        self._log = log
        self._clock = clock
        self._registry = registry
        self._dlq_topic = dlq_topic
        self._record: Record | None = None
        self._crash_in: int | None = None
        self.writes = 0
        # Simulated time each sink call takes: a ledger write, an already_applied check or a
        # notification (a slow database: task T6). Duplicates absorbed by the ledger pay it too.
        self.latency_ms = 0
        self.logs: list[str] = []  # tasks share this list with the consumer's log

    # called by the consumer before each record
    def begin(self, record: Record) -> None:
        self._record = record

    def arm_crash(self, after_writes: int) -> None:
        """Crash the process when a write is attempted after `after_writes` more writes."""
        if after_writes < 0:
            raise ValueError("after_writes must be >= 0")
        self._crash_in = after_writes

    def _round_trip(self) -> None:
        if self.latency_ms:
            self._clock.advance(self.latency_ms)

    def disarm_crash(self) -> None:
        self._crash_in = None

    def _before_write(self) -> None:
        if self._crash_in is not None:
            if self._crash_in == 0:
                self._crash_in = None
                raise SimulatedCrash("injected crash between writes")
            self._crash_in -= 1
        self.writes += 1

    def _source(self) -> tuple[str, int, int] | None:
        r = self._record
        return (r.topic, r.partition, r.offset) if r is not None else None

    # ---- what the handler may do ----

    @property
    def now(self) -> int:
        return self._clock.now

    @property
    def record(self) -> Record | None:
        return self._record

    def write_ledger(self, effect_id: str, payload: dict[str, Any], kind: str = "ledger") -> bool:
        """Apply an effect to the ledger. False if an idempotent ledger absorbed a duplicate."""
        self._before_write()
        inserted = self._store.write_ledger(effect_id, kind, payload, self._source(), self.now)
        self._round_trip()
        return inserted

    def notify(self, effect_id: str, payload: dict[str, Any], channel: str = "email") -> None:
        """Send an external side effect. It can never be taken back."""
        self._before_write()
        self._store.write_outbox(effect_id, channel, payload, self._source(), self.now)
        self._round_trip()

    def log(self, message: str) -> None:
        """Write a line to the consumer's log (what `tail_logs` shows the agent)."""
        self.logs.append(f"handler: {message}")

    def already_applied(self, effect_id: str, table: str = "ledger") -> bool:
        """Whether the effect is already in `table`: "ledger" (the default) or "outbox"."""
        if table not in ("ledger", "outbox"):
            raise ValueError(f"no such table: {table!r} (use 'ledger' or 'outbox')")
        applied = self._store.has_effect(effect_id, table)
        self._round_trip()
        return applied

    def dead_letter(self, reason: str) -> Record:
        """Send the record being handled to the DLQ, with its origin and the reason."""
        if self._record is None:
            raise NoCurrentRecord("dead_letter() needs a record being handled")
        if self._dlq_topic is None:
            raise RuntimeError("this pipeline has no DLQ topic")
        self._before_write()
        return dlq.dead_letter(self._log, self._record, reason,
                               dlq_topic=self._dlq_topic, timestamp=self.now)

    def decode(self, value: bytes | None, reader: dict[str, Any] | None = None) -> Decoded:
        if self._registry is None:
            raise RuntimeError("this pipeline has no schema registry")
        return self._registry.decode(value, reader)

    # EffectSink compatibility, so handlers written against ListSink still run
    def emit(self, kind: str, effect_id: str, payload: dict[str, Any]) -> None:
        if kind == "notify":
            self.notify(effect_id, payload)
        else:
            self.write_ledger(effect_id, payload, kind=kind)
