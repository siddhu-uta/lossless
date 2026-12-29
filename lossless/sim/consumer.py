"""Consumer runtime: poll, run the handler, commit.

The bugs real pipelines have come straight out of these semantics:
- A handler exception stops its partition at the failing record, and every
  later poll retries it (head-of-line blocking by a poison pill).
- commit_mode="after": a crash before the commit redelivers the batch (duplicates).
- commit_mode="before": a crash after the commit loses the rest of the batch.
- A rebalance discards positions, so uncommitted work is redelivered.
- Reading below the log start (expired or deleted) jumps per auto_offset_reset:
  silent loss with "latest", a skip to the new start with "earliest".
- A SimulatedCrash raised inside the handler (between two writes) is a process
  crash, not a handler error: the partition is not marked failed, and the
  consumer is down until restarted.
- With a handler_factory, every start builds a fresh handler, as a real process
  restart would: in-memory state (a dedup set held in a variable) does not survive.
  If the factory raises (a handler file that does not compile), the process
  fails to start: the consumer is "crashed" and does not join the group.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Literal, Protocol

from lossless.sim.group import ConsumerGroup, ResetPolicy, TopicPartition
from lossless.sim.log import Log, OffsetOutOfRange, Record


class SimulatedCrash(Exception):
    """The consumer process died mid-poll (injected)."""


class ConsumerNotRunning(Exception):
    pass


class EffectSink(Protocol):
    """What the handler receives. A sink may also define begin(record), which the
    consumer calls before each record (HandlerContext uses it to tag writes)."""

    def emit(self, kind: str, effect_id: str, payload: dict[str, Any]) -> None: ...


@dataclass
class ListSink:
    """Minimal sink for tests: records every emitted effect in order."""

    effects: list[tuple[str, str, dict[str, Any]]] = field(default_factory=list)

    def emit(self, kind: str, effect_id: str, payload: dict[str, Any]) -> None:
        self.effects.append((kind, effect_id, payload))


Handler = Callable[[Record, EffectSink], None]


@dataclass
class PollResult:
    processed: int = 0
    failures: list[tuple[TopicPartition, int, str]] = field(default_factory=list)


def evicted(consumer: Any, started: int | None) -> bool:
    """Has this poll outlasted max.poll.interval.ms? If so, log it as Kafka reports it."""
    limit = consumer.max_poll_interval_ms
    if limit is None or started is None:
        return False
    took = consumer.sink.now - started
    if took <= limit:
        return False
    consumer.logs.append(f"{consumer.member_id}: WARN commit failed: the poll took {took} ms, over "
                         f"max.poll.interval.ms={limit}; the group evicted this member, and the batch "
                         f"will be redelivered")
    return True


class Consumer:
    def __init__(
        self,
        member_id: str,
        group: ConsumerGroup,
        log: Log,
        topics: list[str],
        handler: Handler,
        sink: EffectSink,
        *,
        max_poll_records: int = 50,
        commit_mode: Literal["after", "before"] = "after",
        auto_offset_reset: ResetPolicy = "earliest",
        handler_factory: Callable[[], Handler] | None = None,
    ) -> None:
        self.member_id = member_id
        self.group = group
        self.log = log
        self.topics = topics
        self.handler = handler
        self.handler_factory = handler_factory
        self.sink = sink
        self.max_poll_records = max_poll_records
        self.commit_mode = commit_mode
        self.auto_offset_reset = auto_offset_reset
        self.state: Literal["stopped", "running", "crashed"] = "stopped"
        self.positions: dict[TopicPartition, int] = {}
        self.logs: list[str] = []
        self._generation = -1
        # Kafka's max.poll.interval.ms, in simulated time (read from the sink's clock). A poll
        # whose work outlasts it gets the member evicted: its commit fails (task T6).
        self.max_poll_interval_ms: int | None = None

    # lifecycle
    def _close_handler(self) -> None:
        close = getattr(self.handler, "close", None)
        if callable(close):
            close()  # an isolated handler's process exits with the consumer

    def start(self) -> None:
        if self.handler_factory is not None:
            self._close_handler()
            try:
                self.handler = self.handler_factory()
            except Exception as exc:  # noqa: BLE001 - a broken deploy, reported in the log
                self.state = "crashed"
                self.positions.clear()
                self.logs.append(f"{self.member_id}: FAILED TO START ({type(exc).__name__}: {exc})")
                return
        self.group.join(self.member_id)
        self.state = "running"
        self.positions.clear()
        self.logs.append(f"{self.member_id}: started")

    def stop(self) -> None:
        if self.handler_factory is not None:
            self._close_handler()
        self.group.leave(self.member_id)
        self.state = "stopped"
        self.positions.clear()
        self.logs.append(f"{self.member_id}: stopped")

    def restart(self) -> None:
        if self.state == "running":
            self.stop()
        self.start()

    def _crash(self, why: str) -> None:
        if self.handler_factory is not None:
            self._close_handler()
        self.group.leave(self.member_id)  # session expiry, collapsed to immediate
        self.state = "crashed"
        self.positions.clear()
        self.logs.append(f"{self.member_id}: CRASHED ({why})")

    # polling
    def assigned(self) -> list[TopicPartition]:
        return sorted(self.group.assignment(self.log, self.topics).get(self.member_id, []))

    def _position(self, tp: TopicPartition) -> int:
        if tp not in self.positions:
            self.positions[tp] = self.group.committed_offset(tp, self.log, self.auto_offset_reset)
        return self.positions[tp]

    def _fetch(self, tp: TopicPartition) -> list[Record]:
        pos = self._position(tp)
        try:
            return self.log.read(tp[0], tp[1], pos, self.max_poll_records)
        except OffsetOutOfRange:
            new = (
                self.log.start_offset(*tp)
                if self.auto_offset_reset == "earliest"
                else self.log.end_offset(*tp)
            )
            self.logs.append(
                f"{self.member_id}: WARN offset {pos} out of range on {tp[0]}-{tp[1]}, "
                f"resetting to {self.auto_offset_reset} ({new})"
            )
            self.positions[tp] = new
            return self.log.read(tp[0], tp[1], new, self.max_poll_records)

    def poll_once(self, *, crash_after: int | None = None) -> PollResult:
        """One poll over every assigned partition.

        crash_after: inject a process crash after that many records were handled
        in this poll (0 = crash before the first one).
        """
        if self.state != "running":
            raise ConsumerNotRunning(f"{self.member_id} is {self.state}")
        if self.group.generation != self._generation:
            self.positions.clear()  # rebalance: restart from committed offsets
            self._generation = self.group.generation

        result = PollResult()
        begin = getattr(self.sink, "begin", None)
        started = getattr(self.sink, "now", None)
        for tp in self.assigned():
            batch = self._fetch(tp)
            if not batch:
                continue
            if self.commit_mode == "before":
                self.group.commit(tp, batch[-1].offset + 1)
            for record in batch:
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
                    self.logs.append(
                        f"{self.member_id}: ERROR unprocessable record at "
                        f"{tp[0]}-{tp[1]} offset={record.offset}: {msg}"
                    )
                    result.failures.append((tp, record.offset, msg))
                    break
                self.positions[tp] = record.offset + 1
                result.processed += 1
            if self.commit_mode == "after":
                if evicted(self, started):
                    self.positions.clear()  # rejoin: start again from the committed offsets
                    return result
                self.group.commit(tp, self.positions[tp])
        return result

    def run(self, polls: int) -> PollResult:
        total = PollResult()
        for _ in range(polls):
            r = self.poll_once()
            total.processed += r.processed
            total.failures.extend(r.failures)
        return total
