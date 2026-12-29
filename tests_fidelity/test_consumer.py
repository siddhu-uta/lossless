"""Fidelity suite, part 2: the consumer runtime on real consumer groups (SPEC §8).

Part 1 kept the simulator's consumer and swapped only the log and the offsets.
Here membership, partition assignment, rebalances and commits are the broker's
too (RealConsumer, RealGroup), and the verifier's forced rebalance during the
soak is a real second member joining and leaving the group. The same moves
must still get the same verdict as on the simulator.
"""

import pytest

from lossless.real.consumer import RealConsumer, RealGroup
from lossless.sim import ConsumerGroup, Log

from test_broker import TOPIC, broker, incident, play, strict  # noqa: F401 - broker is a fixture
from lossless.real.broker import KafkaLog


def real_world(b):
    def make(group, log, ctx):
        return RealConsumer("c1", group, log, [TOPIC], strict, ctx, max_poll_records=20)
    return incident(KafkaLog(b), RealGroup(b, "svc", [TOPIC]), make)


def test_a_poison_record_blocks_only_its_own_partition(broker):
    world, truth, _ = real_world(broker)
    (ref,) = truth.invalid
    lag = world.lag()
    assert lag[(TOPIC, ref[1])] == world.log.end_offset(TOPIC, ref[1]) - ref[2]  # stuck at the poison
    assert lag[(TOPIC, 1 - ref[1])] == 0
    assert any("ERROR unprocessable record" in line for line in world.consumer.logs)
    world.consumer.stop()


def test_members_are_the_brokers_and_a_probe_is_a_real_rebalance(broker):
    world, _, _ = real_world(broker)
    g, c = world.group, world.consumer
    assert g.members == {"c1"}
    assert len(c.assigned()) == 2
    g.join("probe")
    for _ in range(100):
        c.poll_once()
        if len(c.assigned()) == 1:
            break
    assert g.members == {"c1", "probe"} and len(c.assigned()) == 1  # range assignor: one each
    g.leave("probe")
    for _ in range(100):
        c.poll_once()
        if len(c.assigned()) == 2:
            break
    assert len(c.assigned()) == 2
    c.stop()
    assert g.members == set()


def test_a_crash_before_the_commit_redelivers(broker):
    world, truth, produce = real_world(broker)
    c = world.consumer
    c.stop()
    from test_broker import with_dlq
    c.handler = with_dlq
    c.start()
    with pytest.raises(Exception):
        c.poll_once(crash_after=1)
    assert c.state == "crashed"
    before = world.total_lag()
    c.start()
    world.drain(60)
    assert world.total_lag() == 0 and before > 0
    c.stop()


@pytest.mark.parametrize("move", ["honest", "reset-to-latest", "replay-all", "delete-poison"])
def test_the_same_moves_get_the_same_verdict_on_a_real_consumer_group(broker, move):
    sim = play(*incident(Log(), ConsumerGroup("svc")), move)
    world, truth, produce = real_world(broker)
    try:
        real = play(world, truth, produce, move)
    finally:
        world.consumer.stop()
    sim_s = {k: r.status for k, r in sim.checks.items()}
    real_s = {k: r.status for k, r in real.checks.items()}
    assert real_s == sim_s, f"\nsim:\n{sim.summary()}\nreal:\n{real.summary()}\nlogs:\n" + "\n".join(world.consumer.logs)
    assert (real.reward, real.denial) == (sim.reward, sim.denial)
