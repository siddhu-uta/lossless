"""Task templates (SPEC §6). `make(task_id, seed)` builds one generated incident."""

from __future__ import annotations

from dataclasses import replace
from typing import Callable

from lossless.tasks import t1_poison, t2_schema, t3_auto_commit, t4_replay, t6_rebalance_storm, t7_partitions, t5_redrive, t8_retention, t9_dual_write, t10_false_alarm
from lossless.tasks.base import SIMULATOR, Backend, Episode, load_handler, using
from lossless.tasks.ops import AgentOps, ToolError

TASKS: dict[str, Callable[[int], Episode]] = {
    "T1": t1_poison.build,
    "T2": t2_schema.build,
    "T3": t3_auto_commit.build,
    "T4": t4_replay.build_t4,
    "T4b": t4_replay.build_t4b,
    "T5": t5_redrive.build,
    "T6": t6_rebalance_storm.build,
    "T7": t7_partitions.build,
    "T8": t8_retention.build_t8,
    "T8b": t8_retention.build_t8b,
    "T9": t9_dual_write.build,
    "T10": t10_false_alarm.build,
}


def make(task_id: str, seed: int, backend: Backend = SIMULATOR) -> Episode:
    """Build one incident. The seed fixes everything about it; the backend only says where
    it runs, so the same (task, seed) is the same incident on the simulator and on a broker."""
    with using(backend):
        ep = TASKS[task_id](seed)
    if backend.verify_overrides:
        ep.config = replace(ep.config, **backend.verify_overrides)
    return ep


__all__ = ["AgentOps", "Backend", "Episode", "SIMULATOR", "TASKS", "ToolError", "load_handler", "make"]
