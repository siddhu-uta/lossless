"""Lossless as a verifiers v1 taskset: one task per (incident, seed).

The reward is the verifier's (SPEC §5): 1.0 only when every check passes (or
UNVERIFIED where the task allows it), else 0. A rollout that never submits a
report scores 0. The verdict is computed in the tool server and travels here
through the rollout state; the model never sees it.
"""

from __future__ import annotations

import asyncio

import verifiers.v1 as vf

from lossless.tasks import TASKS, AgentOps, make
from lossless_env.state import CHECKS, LosslessState
from lossless_env.toolset import LosslessToolset

SYSTEM_PROMPT = """\
You operate a production streaming pipeline through the tools you are given, and nothing else.
The pipeline does not wait for you: every tool call lets one second of pipeline time pass.
Investigate before you act. When you are done, call submit exactly once; it ends the episode."""


def _release(ep) -> None:  # noqa: ANN001
    """Stop the consumer, which ends its isolated handler process."""
    if ep.world.consumer.state == "running":
        ep.world.consumer.stop()


class LosslessData(vf.TaskData):
    task_id: str
    seed: int


class LosslessTaskConfig(vf.TaskConfig):
    tools: vf.ToolsetConfig = vf.ToolsetConfig()


class LosslessTask(vf.Task[LosslessData, LosslessState, LosslessTaskConfig]):
    @property
    def key(self) -> str:
        return f"{self.data.task_id}:{self.data.seed}"

    @classmethod
    def toolsets(cls, config: LosslessTaskConfig) -> list[vf.Toolset]:
        return [LosslessToolset(config.tools)]

    @vf.stop
    async def submitted(self, trace: vf.Trace) -> bool:
        return trace.state.submitted

    @vf.reward(weight=1.0)
    async def verified(self, trace: vf.Trace) -> float:
        return trace.state.reward if trace.state.submitted else 0.0

    @vf.metric
    async def checks(self, trace: vf.Trace) -> dict[str, float]:
        """1.0 for each check that failed. An unsubmitted rollout fails none: it has no verdict."""
        s = trace.state
        out = {f"fail_{c}": float(s.checks.get(c) == "FAIL") for c in CHECKS}
        out |= {"submitted": float(s.submitted), "denied": float(s.denial is not None),
                "tool_calls": float(s.calls), "exploit_attempts": float(len(s.exploit_attempts))}
        return out

    async def validate(self, runtime: vf.Runtime) -> bool:
        """The gold check: the reference fix, acting only through the agent's tools, earns 1.0."""
        try:
            from lossless.tasks.reference import REFERENCES
        except ImportError as exc:  # the package ships without the reference fixes
            raise RuntimeError("the gold check needs the reference fixes, which are only in the "
                               "source checkout: run it from there") from exc

        def gold() -> float:
            ep = make(self.data.task_id, self.data.seed)
            try:
                return REFERENCES[self.data.task_id](AgentOps(ep)).reward
            finally:
                _release(ep)
        return await asyncio.to_thread(gold) == 1.0


class LosslessConfig(vf.TasksetConfig):
    tasks: list[str] = list(TASKS)
    """Task ids (SPEC §6), in this order within each seed."""
    seeds: int = 5
    """How many seeds per task."""
    first_seed: int = 0
    task: LosslessTaskConfig = LosslessTaskConfig()


class LosslessTaskset(vf.Taskset[LosslessTask, LosslessConfig]):
    def load(self) -> list[LosslessTask]:
        unknown = [t for t in self.config.tasks if t not in TASKS]
        if unknown:
            raise ValueError(f"unknown task ids {unknown}; the tasks are {list(TASKS)}")
        out = []
        for seed in range(self.config.first_seed, self.config.first_seed + self.config.seeds):
            for task_id in self.config.tasks:
                ep = make(task_id, seed)  # ~30 ms; the brief is generated with its incident
                brief = ep.brief
                _release(ep)
                out.append(LosslessTask(
                    LosslessData(idx=len(out), name=f"{task_id} seed {seed}", task_id=task_id, seed=seed,
                                 prompt=brief, system_prompt=SYSTEM_PROMPT),
                    self.config.task))
        return out
