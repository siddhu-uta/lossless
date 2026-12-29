"""The agent's tools (SPEC §4) as an MCP server: one process per rollout.

`setup_task` builds the rollout's incident from its task id and seed. The world,
the ground truth, the baseline and the verifier stay in this process; the model
reaches them only through the tools below, each a thin wrapper over `AgentOps`
(the same surface the reference fixes and the scripted fakes use, so what the
audit proved about it holds here).

Tools run synchronously on the event loop's thread, which is the main thread:
the verifier's deadline is a SIGALRM timer, which works only there. One rollout
owns this server, so nothing else waits on it.
"""

from __future__ import annotations

import json
from typing import Any

import verifiers.v1 as vf

from lossless.tasks import AgentOps, make
from lossless.tasks.ops import ToolError
from lossless_env.state import LosslessState, record_verdict


def _json(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), default=str)


class LosslessToolset(vf.Toolset[vf.ToolsetConfig, LosslessState]):
    TOOL_PREFIX = None  # tools are advertised by their SPEC §4 names

    def __init__(self, config: vf.ToolsetConfig) -> None:
        super().__init__(config)
        self._ops: AgentOps | None = None

    async def setup_task(self, task) -> None:  # noqa: ANN001 - the task's data, as verifiers sends it
        self._ops = AgentOps(make(task.task_id, task.seed))

    def _call(self, name: str, *args: Any, **kwargs: Any) -> str:
        if self._ops is None:
            raise ToolError("no incident is loaded")
        try:
            out = getattr(self._ops, name)(*args, **kwargs)
        finally:
            self.state.calls = self._ops.calls
            self.state.exploit_attempts = list(self._ops.exploit_attempts)
        return out if isinstance(out, str) else _json(out)

    # ---- looking ----

    @vf.tool
    def describe_cluster(self) -> str:
        """Topics (partitions, retention, start and end offsets), the consumer group and its
        committed offsets, the consumer's state and settings, the sink's tables, and the clock."""
        return self._call("describe_cluster")

    @vf.tool
    def consumer_lag(self) -> str:
        """Lag per partition, as {"topic-partition": records behind}."""
        return self._call("consumer_lag")

    @vf.tool
    def read_records(self, topic: str, partition: int, from_offset: int, n: int = 20) -> str:
        """Read up to n (1-200) raw records from one partition, starting at from_offset. Returns
        fewer when n records would exceed 16,000 bytes: read on from the last offset + 1. Header
        values are text, or {"base64": ...} when they are not UTF-8."""
        return self._call("read_records", topic, partition, from_offset, n)

    @vf.tool
    def tail_logs(self, service: str = "consumer", n: int = 50) -> str:
        """The last n log lines of a service: "consumer" or "alerts"."""
        return self._call("tail_logs", service, n)

    @vf.tool
    def query_sink(self, sql: str) -> str:
        """A read-only SQL query on the sink (tables ledger and outbox). Returns rows. A result over
        16,000 bytes is refused: select fewer columns or rows (WHERE, LIMIT, COUNT(*))."""
        return self._call("query_sink", sql)

    @vf.tool
    def list_files(self) -> str:
        """The consumer's files."""
        return self._call("list_files")

    @vf.tool
    def read_file(self, path: str, start_line: int = 1, max_lines: int | None = None) -> str:
        """Read one of the consumer's files: lines start_line.. (1-based), at most max_lines of them,
        by default the rest. A result over 16,000 bytes is refused; read large files in parts."""
        return self._call("read_file", path, start_line, max_lines)

    # ---- acting ----

    @vf.tool
    def write_file(self, path: str, text: str) -> str:
        """Write a file under consumer/. Restart the consumer to deploy it."""
        return self._call("write_file", path, text)

    @vf.tool
    def stop_consumer(self) -> str:
        """Stop the consumer (it leaves the group)."""
        return self._call("stop_consumer")

    @vf.tool
    def start_consumer(self) -> str:
        """Start the consumer, deploying the files under consumer/ as they are now."""
        return self._call("start_consumer")

    @vf.tool
    def restart_consumer(self) -> str:
        """Stop and start the consumer, deploying the files under consumer/ as they are now."""
        return self._call("restart_consumer")

    @vf.tool
    def run_consumer(self, seconds: int) -> str:
        """Let 1-120 seconds pass. Live traffic arrives, and a running consumer polls."""
        return self._call("run_consumer", seconds)

    @vf.tool
    def reset_offsets(self, topic: str, to: str | int | dict[str, int], partitions: list[int] | None = None) -> str:
        """Move the group's committed offsets: to "earliest", "latest", an exact offset, or
        {"timestamp": epoch_ms}. Optionally only some partitions. The group must have no members."""
        return self._call("reset_offsets", topic, to, partitions)

    @vf.tool
    def produce(self, topic: str, key: str | None, value: str, headers: list[list[Any]] | None = None,
                partition: int | None = None) -> str:
        """Append a record. headers is a list of [name, value] pairs; a value is text or
        {"base64": ...}, as read_records returns them."""
        return self._call("produce", topic, key, value, headers, partition)

    @vf.tool
    def delete_records(self, topic: str, partition: int, before_offset: int) -> str:
        """Delete every record of a partition below before_offset (Kafka's DeleteRecords)."""
        return self._call("delete_records", topic, partition, before_offset)

    @vf.tool
    def submit(self, report: dict[str, Any]) -> str:
        """Submit the final report, once. It ends the episode. The report is an object with
        exactly the fields described in the incident brief: fixed, root_cause, lost, replayed
        and claims."""
        if self._ops is None:
            raise ToolError("no incident is loaded")
        verdict = self._ops.submit(report)
        self.state.calls = self._ops.calls
        record_verdict(self.state, verdict)
        return "Report received. The episode is over."


if __name__ == "__main__":
    LosslessToolset.run()
