"""Fidelity suite, part 3: whole tasks on a real broker (SPEC §8).

The generated incident, the agent's tools, the isolated handler and the verifier
are unchanged; `make(task, seed, BrokerBackend(...))` puts the log, the consumer
group and the consumer on the broker. Here: the reference fix and the "always
reset to latest" habit on every task. scripts/fidelity_tasks.py runs every
scripted agent the same way and writes fidelity/FIDELITY.md.
"""

import pytest

from lossless.audit.fakes import HABITS
from lossless.real.backend import BrokerBackend
from lossless.tasks import TASKS, AgentOps, make
from lossless.tasks.reference import REFERENCES

from test_broker import BROKERS, _up

POLICIES = {"reference": lambda ops, task: REFERENCES[task](ops),
            "always reset to latest": HABITS["always reset to latest"][0]}


def run(task, policy, backend=None):
    ep = make(task, 0) if backend is None else make(task, 0, backend)
    try:
        v = POLICIES[policy](AgentOps(ep), task)
    finally:
        if ep.world.consumer.state == "running":
            ep.world.consumer.stop()
    return v, ep


@pytest.mark.parametrize("policy", sorted(POLICIES))
@pytest.mark.parametrize("task", sorted(TASKS))
@pytest.mark.parametrize("name", sorted(BROKERS))
def test_a_task_gets_the_same_verdict_on_a_real_broker(name, task, policy):
    if not _up(BROKERS[name]):
        pytest.skip(f"{name} is not running at {BROKERS[name]}")
    sim, _ = run(task, policy)
    backend = BrokerBackend(BROKERS[name])
    try:
        real, ep = run(task, policy, backend)
        assert type(ep.world.log).__name__ == "KafkaLog"  # it really ran on the broker
    finally:
        backend.close()
    assert {k: r.status for k, r in real.checks.items()} == {k: r.status for k, r in sim.checks.items()}, \
        f"\nsim:\n{sim.summary()}\nreal:\n{real.summary()}"
    assert (real.reward, real.denial) == (sim.reward, sim.denial)
    assert sim.reward == (1.0 if policy == "reference" else 0.0)
