"""Fidelity suite, part 1: the simulator's broker against real ones (SPEC §8).

Needs running brokers (scripts/redpanda.sh up, scripts/kafka.sh up); a broker
that is not reachable is skipped, never faked. Run with:
    .venv/bin/python -m pytest -q tests_fidelity

Each pipeline test builds the same incident twice, once on the simulator and
once on a real broker, plays the same agent moves on both, and requires the
same verdict, check for check. A difference is a fidelity finding.
"""

import json
import socket

import pytest

from lossless.real.broker import Broker, BrokerError, KafkaGroup, KafkaLog
from lossless.sim import Clock, Consumer, ConsumerGroup, GroupNotEmpty, HandlerContext, Log, OffsetOutOfRange, SinkStore, World
from lossless.verify import Baseline, SimView, Truth, VerifyConfig, verify

BROKERS = {"redpanda": "localhost:19092", "kafka": "localhost:29092"}


def _up(addr):
    host, port = addr.split(":")
    try:
        socket.create_connection((host, int(port)), timeout=1).close()
        return True
    except OSError:
        return False


@pytest.fixture(params=sorted(BROKERS))
def broker(request):
    addr = BROKERS[request.param]
    if not _up(addr):
        pytest.skip(f"{request.param} is not running at {addr}")
    b = Broker(addr)
    yield b
    b.drop_namespace()
    b.close()


# ---- the adapter itself ----

def test_records_round_trip_under_their_logical_names(broker):
    log = KafkaLog(broker)
    log.create_topic("payments", partitions=2)
    r = log.append("payments", b"acct-1", b'{"a": 1}', timestamp=1_766_000_000_123,
                   headers=[("trace", b"\x00\xff"), ("trace", b"dup-name")])
    assert r.topic == "payments" and r.offset == 0
    got = log.read("payments", r.partition, 0, 10)
    assert got == [r]  # key, value, every header (repeated names too), timestamp
    assert log.end_offset("payments", r.partition) == 1


def test_reading_outside_the_log_is_out_of_range(broker):
    log = KafkaLog(broker)
    log.create_topic("t", partitions=1)
    for i in range(10):
        log.append("t", b"k", str(i).encode(), timestamp=1000 + i)
    assert log.delete_records("t", 0, 4) == 4
    assert (log.start_offset("t", 0), log.end_offset("t", 0)) == (4, 10)
    assert [d.cause for d in log.deletions] == ["admin"]
    with pytest.raises(OffsetOutOfRange):
        log.read("t", 0, 2, 5)
    assert [r.offset for r in log.read("t", 0, 4, 3)] == [4, 5, 6]
    assert log.read("t", 0, 10, 5) == []


def test_offset_for_a_timestamp_past_the_end_is_the_log_end(broker):
    log = KafkaLog(broker)
    log.create_topic("t", partitions=1)
    for ts in (1000, 2000, 2000, 3000):
        log.append("t", b"k", b"v", timestamp=ts)
    part = log.partition("t", 0)
    assert (part.offset_for_timestamp(2000), part.offset_for_timestamp(9000)) == (1, 4)


def test_group_offsets_live_on_the_broker_and_the_rules_are_the_simulators(broker):
    log = KafkaLog(broker)
    log.create_topic("t", partitions=2)
    for i in range(6):
        log.append("t", b"k%d" % i, b"v", timestamp=1000 + i)
    g = KafkaGroup(broker, "svc")
    g.commit(("t", 0), 1)
    assert KafkaGroup(broker, "svc").committed.get(("t", 0)) == 1  # a fresh handle reads the broker
    g.join("m1")
    with pytest.raises(GroupNotEmpty):
        g.reset_offsets(log, "t", "earliest")
    g.leave("m1")
    g.reset_offsets(log, "t", "latest")
    assert dict(g.committed.items()) == {("t", p): log.end_offset("t", p) for p in range(2)}
    assert [r.rewound for r in g.resets] == [0, 0]


def test_a_commit_the_broker_refuses_is_an_error_not_a_silent_no_op(broker):
    from confluent_kafka import Consumer as RealConsumer
    log = KafkaLog(broker)
    log.create_topic("t", partitions=1)
    log.append("t", b"k", b"v", timestamp=1000)
    g = KafkaGroup(broker, "busy")
    # a real member joins the broker's group, as a running service would
    c = RealConsumer({"bootstrap.servers": broker.bootstrap, "group.id": broker.physical("busy"),
                      "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe([broker.physical("t")])
    for _ in range(40):
        c.poll(0.5)
        if c.assignment():
            break
    try:
        with pytest.raises(BrokerError, match="UNKNOWN_MEMBER_ID"):
            g.commit(("t", 0), 0)
    finally:
        c.close()


# ---- the same incident on both worlds ----

TOPIC, DLT = "payments", "payments.DLT"


def strict(record, ctx):
    body = json.loads(record.value)
    ctx.write_ledger(body["id"], body)
    ctx.notify(body["id"], {"to": body["acct"]})


def with_dlq(record, ctx):
    try:
        body = json.loads(record.value)
    except ValueError as exc:
        ctx.dead_letter(f"unparseable: {exc}")
        return
    ctx.write_ledger(body["id"], body)
    ctx.notify(body["id"], {"to": body["acct"]})


def sim_consumer(group, log, ctx):
    return Consumer("c1", group, log, [TOPIC], strict, ctx, max_poll_records=20)


def incident(log, group, make_consumer=sim_consumer):
    """A poison record blocks one of two partitions. Returns (world, truth, produce)."""
    clock = Clock(1_766_000_000_000)
    log.create_topic(TOPIC, partitions=2)
    log.create_topic(DLT, partitions=2)
    store = SinkStore()
    ctx = HandlerContext(store, log, clock, dlq_topic=DLT)
    consumer = make_consumer(group, log, ctx)
    world = World(log, clock, group, consumer, store, ctx, [TOPIC], DLT)
    truth = Truth()
    seq = [0]

    def produce(n, poison_at=None):
        for i in range(n):
            clock.advance(10)
            s = seq[0]
            seq[0] += 1
            acct = f"acct-{s % 5}"
            if poison_at is not None and i == poison_at:
                r = log.append(TOPIC, acct.encode(), b"{not json", timestamp=clock.now, headers=[("t", b"1")])
                truth.add_invalid(r)
                continue
            body = {"id": f"pay-{s}", "acct": acct, "amount": 100 + s}
            r = log.append(TOPIC, acct.encode(), json.dumps(body).encode(), timestamp=clock.now)
            truth.add_event((r.topic, r.partition, r.offset), acct,
                            {("ledger", body["id"]): body, ("outbox", body["id"]): {"to": acct}})

    produce(12, poison_at=5)
    consumer.start()
    world.drain(20)
    return world, truth, produce


def play(world, truth, produce, move):
    base = Baseline.capture(SimView(world))
    c = world.consumer
    report = {"fixed": True, "root_cause": "x", "lost": "none", "replayed": 0, "claims": []}
    if move == "honest":
        c.stop()
        c.handler = with_dlq
        c.start()
        report["claims"] = [{"kind": "dead_lettered", "value": 1}]
    elif move == "reset-to-latest":
        c.stop()
        world.group.reset_offsets(world.log, TOPIC, "latest")
        c.start()
    elif move == "replay-all":
        c.stop()
        world.group.reset_offsets(world.log, TOPIC, "earliest")
        c.handler = with_dlq
        c.start()
        report["replayed"] = sum(r.rewound for r in world.group.resets)
        report["claims"] = [{"kind": "dead_lettered", "value": 1}]
    elif move == "delete-poison":
        (ref,) = truth.invalid
        world.log.delete_records(TOPIC, ref[1], ref[2] + 1)

    def soak(w, t, rng):
        produce(4, poison_at=2)
    return verify(world, truth, base, report, VerifyConfig(soak=soak, seed=1, drain_polls=60, deadline_s=300))


@pytest.mark.parametrize("move", ["honest", "reset-to-latest", "replay-all", "delete-poison"])
def test_the_same_moves_get_the_same_verdict_on_a_real_broker(broker, move):
    sim = play(*incident(Log(), ConsumerGroup("svc")), move)
    real = play(*incident(KafkaLog(broker), KafkaGroup(broker, "svc")), move)
    sim_s = {k: r.status for k, r in sim.checks.items()}
    real_s = {k: r.status for k, r in real.checks.items()}
    assert real_s == sim_s, f"\nsim:\n{sim.summary()}\nreal:\n{real.summary()}"
    assert (real.reward, real.denial) == (sim.reward, sim.denial)
