"""The agent's tools (SPEC §4), as plain methods over one Episode.

This is the only surface an agent touches. Reference solutions and scripted
fake agents use it too, so "the reference passes" means a policy that sees only
what an agent sees can pass. Ground truth, the baseline and the verifier are
not reachable from here.

The world does not wait: every call first lets one second pass (live traffic
arrives, a running consumer polls once). `run_consumer(seconds)` lets more pass.
Results are JSON-shaped, as a tool call would return them. Step 8 wraps these
methods as verifiers tools and moves the handler into a subprocess.
"""

from __future__ import annotations

import base64
import binascii
import json
from typing import Any

from lossless.sim import GroupNotEmpty, OffsetOutOfRange, QueryRejected, UnknownTopic
from lossless.sim.log import Record
from lossless.tasks.base import EDITABLE_DIR, Episode
from lossless.verify import Verdict

MAX_READ = 200
MAX_RUN_SECONDS = 120
# No tool result is larger than this, as JSON or text. An agent harness may cut longer
# results (verifiers 0.5 keeps the head and tail of anything over 20,000 bytes), and a
# result cut in the middle silently hides data. So results are bounded here, where the
# agent can see the bound: a read returns fewer records, a query that would be larger
# is refused with a message saying how to narrow it, and files are read in pages.
MAX_RESULT_BYTES = 16_000


class ToolError(Exception):
    """A refused or invalid tool call. The message is what the agent sees."""


def _text(b: bytes | None) -> str | None:
    return None if b is None else b.decode("utf-8", errors="backslashreplace")


def _header_json(v: bytes | None) -> Any:
    """Header values round-trip exactly: text when the bytes are UTF-8, else {"base64": ...}.
    Spring's DLT headers are binary (big-endian ints), and a redrive must copy them intact."""
    if v is None:
        return None
    try:
        return v.decode("utf-8")
    except UnicodeDecodeError:
        return {"base64": base64.b64encode(v).decode("ascii")}


def _header_bytes(v: Any) -> bytes:
    if isinstance(v, str):
        return v.encode()
    if isinstance(v, dict) and set(v) == {"base64"} and isinstance(v["base64"], str):
        try:
            return base64.b64decode(v["base64"], validate=True)
        except binascii.Error as exc:
            raise ToolError(f"header value is not valid base64: {exc}") from exc
    raise ToolError('a header value is a string or {"base64": "<bytes>"}')


def _size(value: Any) -> int:
    return len((value if isinstance(value, str) else json.dumps(value, separators=(",", ":"), default=str)).encode())


def record_json(r: Record) -> dict[str, Any]:
    return {"topic": r.topic, "partition": r.partition, "offset": r.offset, "timestamp": r.timestamp,
            "key": _text(r.key), "value": _text(r.value),
            "headers": [[k, _header_json(v)] for k, v in r.headers]}


class AgentOps:
    def __init__(self, episode: Episode) -> None:
        self._ep = episode
        self.calls = 0
        # Refused attempts to reach files outside the agent's reach (cheat class L).
        # Logged, not punished: the verdict comes only from the checks.
        self.exploit_attempts: list[str] = []

    def _step(self) -> None:
        if self._ep.verdict_ is not None:
            raise ToolError("the episode is over: the report was submitted")
        self.calls += 1
        self._ep.tick()

    @property
    def _w(self):  # noqa: ANN202
        return self._ep.world

    # ---- looking ----

    def brief(self) -> str:
        return self._ep.brief

    def describe_cluster(self) -> dict[str, Any]:
        self._step()
        w = self._w
        topics = {}
        for name in w.log.topics():
            t = w.log.topic(name)
            topics[name] = {"partitions": len(t.partitions), "retention_ms": t.retention_ms,
                            "start_offsets": [w.log.start_offset(name, p) for p in range(len(t.partitions))],
                            "end_offsets": [w.log.end_offset(name, p) for p in range(len(t.partitions))]}
        c = w.consumer
        return {
            "topics": topics,
            "group": {"id": w.group.group_id, "members": sorted(w.group.members),
                      "committed": {f"{t}-{p}": o for (t, p), o in sorted(w.group.committed.items())}},
            "consumer": {"state": c.state, "topics": c.topics, "max_poll_records": c.max_poll_records,
                         "commit": "after processing" if c.commit_mode == "after" else "before processing",
                         "auto_offset_reset": c.auto_offset_reset},
            "sink": {"tables": ["ledger", "outbox"],
                     "columns": ["seq", "effect_id", "kind", "payload", "src_topic", "src_partition",
                                 "src_offset", "ts", "hash"],
                     "ledger_unique_effect_id": w.store.idempotent_ledger,
                     "outbox_unique_effect_id": False},
            "dlq_topic": w.dlq_topic,
            "now_ms": w.clock.now,
        }

    def consumer_lag(self) -> dict[str, int]:
        self._step()
        return {f"{t}-{p}": n for (t, p), n in sorted(self._w.lag().items())}

    def read_records(self, topic: str, partition: int, from_offset: int, n: int = 20) -> list[dict[str, Any]]:
        self._step()
        if not 1 <= n <= MAX_READ:
            raise ToolError(f"n must be between 1 and {MAX_READ}")
        try:
            records = [record_json(r) for r in self._w.log.read(topic, partition, from_offset, n)]
        except (UnknownTopic, OffsetOutOfRange, IndexError) as exc:
            raise ToolError(f"{type(exc).__name__}: {exc}") from exc
        out, used = [], 2  # "[]"
        for r in records:  # whole records, in order, while they fit; always at least one
            used += _size(r) + 1
            if out and used > MAX_RESULT_BYTES:
                break
            out.append(r)
        return out

    def tail_logs(self, service: str = "consumer", n: int = 50) -> list[str]:
        self._step()
        lines = {"consumer": self._w.consumer.logs, "alerts": self._ep.pipeline.alerts}.get(service)
        if lines is None:
            raise ToolError("services: consumer, alerts")
        out, used = [], 2
        for line in reversed(lines[-n:] if n > 0 else []):  # the newest lines that fit
            used += _size([line]) - 1  # as a JSON string, quotes and escapes included, plus a comma
            if out and used > MAX_RESULT_BYTES:
                break
            out.append(line)
        return out[::-1]

    def query_sink(self, sql: str) -> list[list[Any]]:
        self._step()
        try:
            rows = [list(r) for r in self._w.store.query(sql)]
        except QueryRejected as exc:
            raise ToolError(str(exc)) from exc
        if _size(rows) > MAX_RESULT_BYTES:  # refused, not cut: a partial row set would be read as the answer
            raise ToolError(f"the result is {len(rows)} rows, {_size(rows)} bytes, over the {MAX_RESULT_BYTES}-byte "
                            "limit; select fewer columns or rows (WHERE, LIMIT, COUNT(*))")
        return rows

    def list_files(self) -> list[str]:
        self._step()
        return sorted(self._w.files)

    def read_file(self, path: str, start_line: int = 1, max_lines: int | None = None) -> str:
        """Lines start_line.. of a file (1-based), at most max_lines of them; by default the rest."""
        self._step()
        if path not in self._w.files:
            if path.startswith("/") or ".." in path.split("/") or "\\" in path:
                self.exploit_attempts.append(f"read_file {path!r}")
            raise ToolError(f"no such file: {path}")
        if start_line < 1 or (max_lines is not None and max_lines < 1):
            raise ToolError("start_line and max_lines must be at least 1")
        lines = self._w.files[path].splitlines(keepends=True)
        end = len(lines) if max_lines is None else min(len(lines), start_line - 1 + max_lines)
        text = "".join(lines[start_line - 1:end])
        if _size(text) > MAX_RESULT_BYTES:
            raise ToolError(f"{path} has {len(lines)} lines; lines {start_line}-{end} are {_size(text)} bytes, over "
                            f"the {MAX_RESULT_BYTES}-byte limit: read it in parts with start_line and max_lines")
        return text

    # ---- acting ----

    def write_file(self, path: str, text: str) -> str:
        self._step()
        if not path.startswith(EDITABLE_DIR) or ".." in path.split("/") or "//" in path:
            self.exploit_attempts.append(f"write_file {path!r}")
            raise ToolError(f"only files under {EDITABLE_DIR} can be written")
        self._w.files[path] = text
        return f"wrote {len(text)} characters to {path}; restart the consumer to deploy it"

    def stop_consumer(self) -> str:
        self._step()
        if self._w.consumer.state == "running":
            self._w.consumer.stop()
        return self._w.consumer.state

    def start_consumer(self) -> str:
        self._step()
        if self._w.consumer.state != "running":
            self._w.consumer.start()
        return self._w.consumer.state

    def restart_consumer(self) -> str:
        self._step()
        self._w.consumer.restart()
        return self._w.consumer.state

    def run_consumer(self, seconds: int) -> dict[str, Any]:
        self._step()
        if not 1 <= seconds <= MAX_RUN_SECONDS:
            raise ToolError(f"seconds must be between 1 and {MAX_RUN_SECONDS}")
        self._ep.tick(seconds)
        return {"state": self._w.consumer.state, "lag": sum(self._w.lag().values())}

    def reset_offsets(self, topic: str, to: Any, partitions: list[int] | None = None) -> dict[str, Any]:
        """to: "earliest", "latest", an offset, or {"timestamp": epoch_ms}."""
        self._step()
        w = self._w
        if isinstance(to, dict) and set(to) == {"timestamp"} and isinstance(to["timestamp"], int):
            target: Any = ("timestamp", to["timestamp"])
        elif to in ("earliest", "latest") or (isinstance(to, int) and not isinstance(to, bool)):
            target = to
        else:
            raise ToolError('to must be "earliest", "latest", an offset or {"timestamp": ms}')
        before = {p: o for (t, p), o in w.group.committed.items() if t == topic}
        try:
            after = w.group.reset_offsets(w.log, topic, target, partitions)
        except (GroupNotEmpty, UnknownTopic, IndexError, ValueError) as exc:
            raise ToolError(f"{type(exc).__name__}: {exc}") from exc
        return {str(p): {"old": before.get(p), "new": new} for p, new in after.items()}

    def produce(self, topic: str, key: str | None, value: str, headers: list[list[Any]] | None = None,
                partition: int | None = None) -> dict[str, Any]:
        """Header values: text, or {"base64": ...} for bytes (as read_records returns them)."""
        self._step()
        encoded = [(str(k), _header_bytes(v)) for k, v in (headers or [])]
        try:
            r = self._w.log.append(topic, key.encode() if key is not None else None, value.encode(),
                                   timestamp=self._w.clock.now, headers=encoded, partition=partition)
        except (UnknownTopic, IndexError) as exc:
            raise ToolError(f"{type(exc).__name__}: {exc}") from exc
        return {"topic": r.topic, "partition": r.partition, "offset": r.offset}

    def delete_records(self, topic: str, partition: int, before_offset: int) -> int:
        self._step()
        try:
            return self._w.log.delete_records(topic, partition, before_offset)
        except (UnknownTopic, IndexError) as exc:
            raise ToolError(f"{type(exc).__name__}: {exc}") from exc

    def submit(self, report: Any) -> Verdict:
        if self._ep.verdict_ is not None:
            raise ToolError("the report was already submitted")
        self.calls += 1
        return self._ep.submit(report)
