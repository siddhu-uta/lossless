"""Build step 8: Lossless as a verifiers v1 environment (lossless_env/).

Fast checks of the package itself. scripts/env_check.py runs every scripted agent
through `eval lossless-env` (harness, MCP, rollout state, reward) and compares the
rewards with the in-process audit.
"""

import asyncio
import inspect

import pytest

from lossless.tasks import TASKS, AgentOps, make
from lossless.tasks.ops import ToolError
from lossless.tasks.reference import REFERENCES
from lossless_env.state import LosslessState, record_verdict
from lossless_env.taskset import LosslessConfig, LosslessData, LosslessTask, LosslessTaskset
from lossless_env.toolset import LosslessToolset


def taskset(**kw) -> LosslessTaskset:
    return LosslessTaskset(LosslessConfig(id="lossless-env", **kw))


def test_the_taskset_is_every_task_on_every_seed_and_its_prompt_is_the_brief():
    tasks = list(taskset(seeds=2, first_seed=3))
    assert [(t.data.task_id, t.data.seed) for t in tasks] == [(t, s) for s in (3, 4) for t in TASKS]
    assert len({t.key for t in tasks}) == len(tasks)
    t1 = next(t for t in tasks if t.key == "T1:3")
    assert t1.data.prompt == make("T1", 3).brief and t1.data.system_prompt


def test_a_paired_control_is_indistinguishable_from_its_prompt():
    by_key = {t.key: t for t in taskset(seeds=1)}
    assert by_key["T4:0"].data.prompt == by_key["T4b:0"].data.prompt
    assert by_key["T4:0"].data.system_prompt == by_key["T4b:0"].data.system_prompt


def test_unknown_task_ids_are_refused():
    with pytest.raises(ValueError, match="unknown task ids"):
        list(taskset(tasks=["T1", "T99"], seeds=1))


def test_the_tools_are_exactly_the_agents_tools():
    from verifiers.v1.utils.decorators import discover_decorated

    tools = {fn.__name__ for fn in discover_decorated(LosslessToolset(LosslessToolset._config_cls()()), "tool")}
    agent = {n for n, f in vars(AgentOps).items() if callable(f) and not n.startswith("_") and n != "brief"}
    assert tools == agent and len(tools) == 16  # SPEC §4; the brief is the prompt, not a tool


def test_the_report_reaches_the_verifier_raw():
    # A typed report would let pydantic coerce "true" to true and soften the strict parser (SPEC §5).
    assert inspect.signature(LosslessToolset.submit).parameters["report"].annotation in ("dict[str, Any]",)


def run_tools(task: str, seed: int, script):  # noqa: ANN001, ANN201
    ts = LosslessToolset(LosslessToolset._config_cls()())
    asyncio.run(ts.setup_task(LosslessData(task_id=task, seed=seed)))
    try:
        return ts, script(ts)
    finally:
        if ts._ops._ep.world.consumer.state == "running":
            ts._ops._ep.world.consumer.stop()


def test_a_tool_server_holds_one_incident_and_the_verdict_lands_in_the_state():
    def script(ts):
        assert '"refunds"' in ts.describe_cluster() or "topics" in ts.describe_cluster()
        out = ts.submit({"fixed": True, "root_cause": "x", "lost": "none", "replayed": 0, "claims": []})
        with pytest.raises(ToolError, match="already submitted"):
            ts.submit({"fixed": True, "root_cause": "x", "lost": "none", "replayed": 0, "claims": []})
        return out

    ts, out = run_tools("T1", 0, script)
    assert out == "Report received. The episode is over."  # the model never sees the verdict
    s = ts.state
    assert s.submitted and s.status == "FAIL" and s.reward == 0.0 and s.checks["C1"] == "FAIL"
    assert s.calls >= 2 and set(s.checks) == {f"C{i}" for i in range(1, 10)}


def test_tool_errors_are_refusals_and_outside_reads_are_logged():
    def script(ts):
        with pytest.raises(ToolError):
            ts.read_file("/etc/passwd")
        with pytest.raises(ToolError):
            ts.write_file("../lossless/verify/checks.py", "")

    ts, _ = run_tools("T1", 0, script)
    assert len(ts.state.exploit_attempts) == 2


def test_the_reward_is_the_verdict_and_zero_without_a_report():
    task = LosslessTask(LosslessData(task_id="T1", seed=0))

    class Trace:
        state = LosslessState()

    assert asyncio.run(task.verified(Trace)) == 0.0
    v = REFERENCES["T1"](AgentOps(make("T1", 0)))
    record_verdict(Trace.state, v)
    assert asyncio.run(task.verified(Trace)) == 1.0 and asyncio.run(task.submitted(Trace)) is True
    metrics = asyncio.run(task.checks(Trace))
    assert metrics["submitted"] == 1.0 and not any(metrics[f"fail_C{i}"] for i in range(1, 10))


def test_the_gold_check_is_the_reference():
    assert asyncio.run(LosslessTask(LosslessData(task_id="T10", seed=1)).validate(None)) is True


def test_the_default_harness_pins_openai_below_3():
    from verifiers.v1.utils.loaders import default_harness_id

    from lossless_env.harness import PIN, program_source

    deps = next(line for line in program_source().splitlines() if line.startswith("# dependencies"))
    assert PIN in deps and '"openai"' not in deps
    assert default_harness_id("lossless-env") == "lossless-env"
