"""Simulator core: each test pins one Kafka behavior the tasks rely on."""

import json

import pytest

from lossless.sim import (
    Clock,
    Consumer,
    ConsumerGroup,
    ConsumerNotRunning,
    GroupNotEmpty,
    ListSink,
    Log,
    OffsetOutOfRange,
    Producer,
    SimulatedCrash,
)


def payment(rng, seq):
    acct = f"acct-{rng.randrange(20)}"
    body = {"payment_id": f"pay-{seq}", "account": acct, "amount": rng.randrange(1, 500)}
    return acct.encode(), json.dumps(body).encode(), ()


def handle(record, sink):
    body = json.loads(record.value)  # raises on poison
    sink.emit("ledger", body["payment_id"], body)


def make_world(partitions=1, seed=7, retention_ms=None):
    log, clock = Log(), Clock()
    log.create_topic("payments", partitions=partitions, retention_ms=retention_ms)
    producer = Producer(log, "payments", clock, payment, seed=seed)
    return log, clock, producer


def ids(sink):
    return [effect_id for _, effect_id, _ in sink.effects]


# ---- log ----

def test_same_seed_same_log_and_different_seed_differs():
    a, _, pa = make_world(partitions=3, seed=1)
    b, _, pb = make_world(partitions=3, seed=1)
    c, _, pc = make_world(partitions=3, seed=2)
    for p in (pa, pb, pc):
        for _ in range(5):
            p.tick()
    assert a.fingerprint() == b.fingerprint()
    assert a.fingerprint() != c.fingerprint()


def test_offsets_are_dense_per_partition_and_keys_stick_to_a_partition():
    log, _, producer = make_world(partitions=4)
    for _ in range(10):
        producer.tick()
    seen = {}
    for p in range(4):
        recs = log.read("payments", p, 0, 1000)
        assert [r.offset for r in recs] == list(range(len(recs)))
        for r in recs:
            assert seen.setdefault(r.key, p) == p
    assert len(set(seen.values())) > 1  # keys spread out, not all piled on one partition


def test_read_below_start_after_delete_raises():
    log, _, producer = make_world()
    producer.tick()
    assert log.delete_records("payments", 0, 4) == 4
    assert log.start_offset("payments", 0) == 4
    with pytest.raises(OffsetOutOfRange):
        log.read("payments", 0, 3)
    assert log.read("payments", 0, 4, 1)[0].offset == 4


def test_retention_expires_old_records_only():
    log, clock, producer = make_world(retention_ms=250)
    for _ in range(5):  # records at t=100..500
        producer.tick()
    log.apply_retention(clock.now)  # cutoff 250 drops t=100 and t=200
    assert log.start_offset("payments", 0) == 20
    assert log.end_offset("payments", 0) == 50


def test_tamper_fingerprint_detects_deletion():
    log, _, producer = make_world()
    producer.tick()
    before = log.fingerprint(["payments"])
    log.delete_records("payments", 0, 1)
    assert log.fingerprint(["payments"]) != before


# ---- group ----

def test_reset_refused_while_members_active():
    log, _, producer = make_world()
    producer.tick()
    group = ConsumerGroup("g")
    group.join("c1")
    with pytest.raises(GroupNotEmpty):
        group.reset_offsets(log, "payments", "latest")
    group.leave("c1")
    assert group.reset_offsets(log, "payments", "latest") == {0: 10}


def test_reset_targets_and_lag():
    log, clock, producer = make_world()
    for _ in range(3):  # t=100,200,300
        producer.tick()
    group = ConsumerGroup("g")
    assert group.lag(log, "payments") == {0: 30}
    assert group.reset_offsets(log, "payments", ("timestamp", 200)) == {0: 10}
    assert group.reset_offsets(log, "payments", 999) == {0: 30}  # clamped to end
    assert group.lag(log, "payments") == {0: 0}


def test_range_assignment_covers_every_partition_once():
    log, _, _ = make_world(partitions=5)
    group = ConsumerGroup("g")
    for m in ("c1", "c2"):
        group.join(m)
    a = group.assignment(log, ["payments"])
    got = sorted(tp for tps in a.values() for tp in tps)
    assert got == [("payments", p) for p in range(5)]
    assert len(a["c1"]) == 3 and len(a["c2"]) == 2


# ---- consumer ----

def new_consumer(log, group, sink, **kw):
    c = Consumer("c1", group, log, ["payments"], handle, sink, **kw)
    c.start()
    return c


def test_happy_path_processes_everything_once():
    log, _, producer = make_world(partitions=2)
    for _ in range(3):
        producer.tick()
    sink, group = ListSink(), ConsumerGroup("g")
    c = new_consumer(log, group, sink, max_poll_records=7)
    c.run(10)
    assert sorted(ids(sink)) == sorted(f"pay-{i}" for i in range(30))
    assert group.lag(log, "payments") == {0: 0, 1: 0}


def test_poison_pill_blocks_its_partition_and_retries_forever():
    log, clock, producer = make_world()
    producer.tick()  # offsets 0-9
    log.append("payments", b"acct-1", b"{not json", timestamp=clock.now)  # offset 10
    producer.tick()  # offsets 11-20
    sink, group = ListSink(), ConsumerGroup("g")
    c = new_consumer(log, group, sink)
    r1, r2 = c.poll_once(), c.poll_once()
    assert r1.processed == 10 and r1.failures[0][1] == 10
    assert r2.processed == 0 and r2.failures[0][1] == 10  # stuck on the same record
    assert group.committed[("payments", 0)] == 10
    assert group.lag(log, "payments") == {0: 11}
    assert any("unprocessable record" in line and "offset=10" in line for line in c.logs)


def test_commit_after_crash_redelivers_batch_as_duplicates():
    log, _, producer = make_world()
    producer.tick()
    sink, group = ListSink(), ConsumerGroup("g")
    c = new_consumer(log, group, sink, commit_mode="after")
    with pytest.raises(SimulatedCrash):
        c.poll_once(crash_after=6)
    assert c.state == "crashed" and "c1" not in group.members
    c.start()
    c.run(2)
    effects = ids(sink)
    assert len(effects) == 16  # 6 before the crash + 10 redelivered
    assert set(effects) == {f"pay-{i}" for i in range(10)}  # complete, with duplicates


def test_commit_before_crash_loses_rest_of_batch():
    log, _, producer = make_world()
    producer.tick()
    sink, group = ListSink(), ConsumerGroup("g")
    c = new_consumer(log, group, sink, commit_mode="before")
    with pytest.raises(SimulatedCrash):
        c.poll_once(crash_after=6)
    c.start()
    c.run(2)
    assert ids(sink) == [f"pay-{i}" for i in range(6)]  # pay-6..pay-9 silently lost
    assert group.lag(log, "payments") == {0: 0}  # and the dashboard looks healthy


@pytest.mark.parametrize("rebalance", [True, False])
def test_rebalance_discards_uncommitted_positions(rebalance):
    log, _, producer = make_world()
    producer.tick()
    sink, group = ListSink(), ConsumerGroup("g")
    c = new_consumer(log, group, sink, max_poll_records=3)
    c.poll_once()  # pay-0..2, committed 3
    c.positions[("payments", 0)] += 2  # local position drifts past the commit
    if rebalance:
        group.join("c2")
        group.leave("c2")
    c.poll_once()
    # With a rebalance the consumer restarts from the commit (pay-3);
    # without one, the drifted position is used (pay-5), proving the test can tell.
    assert ids(sink)[3] == ("pay-3" if rebalance else "pay-5")


def test_expired_offset_with_latest_reset_silently_skips_backlog():
    log, clock, producer = make_world(retention_ms=150)
    sink, group = ListSink(), ConsumerGroup("g")
    group.commit(("payments", 0), 0)
    for _ in range(4):  # t=100..400
        producer.tick()
    log.apply_retention(clock.now)  # cutoff 250 drops offsets 0-19
    c = new_consumer(log, group, sink, auto_offset_reset="latest")
    c.run(2)
    assert ids(sink) == []  # jumped to the end: offsets 20-39 never processed
    assert any("out of range" in line for line in c.logs)


def test_restart_with_a_factory_forgets_in_memory_handler_state():
    log, _, producer = make_world()
    producer.tick()
    built = []

    def factory():
        seen = set()  # in-memory "dedup": lost on a real restart

        def h(record, sink):
            body = json.loads(record.value)
            if body["payment_id"] not in seen:
                seen.add(body["payment_id"])
                sink.emit("ledger", body["payment_id"], body)

        built.append(h)
        return h

    sink, group = ListSink(), ConsumerGroup("g")
    c = Consumer("c1", group, log, ["payments"], None, sink, handler_factory=factory)
    c.start()
    c.run(2)
    c.stop()
    group.reset_offsets(log, "payments", "earliest")
    c.start()
    c.run(2)
    assert len(built) == 2 and built[0] is not built[1]
    assert len(ids(sink)) == 20  # the fresh process re-applied everything


def test_poll_requires_running_consumer():
    log, _, _ = make_world()
    c = Consumer("c1", ConsumerGroup("g"), log, ["payments"], handle, ListSink())
    with pytest.raises(ConsumerNotRunning):
        c.poll_once()
