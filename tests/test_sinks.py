"""Build step 2: ledger, outbox, DLQ and schema registry.

Each test pins one rule the verifier (C1-C9) will depend on.
"""

import json

import pytest

from lossless.sim import (
    Clock,
    Consumer,
    ConsumerGroup,
    HandlerContext,
    IncompatibleSchema,
    InvalidSchema,
    Log,
    NoCurrentRecord,
    QueryRejected,
    SchemaRegistry,
    SerializationError,
    SimulatedCrash,
    SinkStore,
    dlq,
)

PAYMENT_V1 = {"name": "Payment", "fields": [
    {"name": "payment_id", "type": "string"},
    {"name": "account", "type": "string"},
    {"name": "amount", "type": "int"},
]}


def world(*, idempotent=False, partitions=1, dlq_partitions=1):
    log, clock = Log(), Clock()
    log.create_topic("payments", partitions=partitions)
    log.create_topic("payments.DLT", partitions=dlq_partitions)
    store = SinkStore(idempotent_ledger=idempotent)
    registry = SchemaRegistry()
    ctx = HandlerContext(store, log, clock, registry=registry, dlq_topic="payments.DLT")
    return log, clock, store, registry, ctx


def put(log, clock, n, start=0, partition=None):
    for i in range(start, start + n):
        body = {"payment_id": f"pay-{i}", "account": f"acct-{i % 3}", "amount": 10 + i}
        log.append("payments", f"acct-{i % 3}".encode(), json.dumps(body).encode(),
                   timestamp=clock.now, partition=partition)


def pay_and_notify(record, ctx):
    body = json.loads(record.value)
    ctx.write_ledger(body["payment_id"], body)
    ctx.notify(body["payment_id"], {"to": body["account"]})


def dedup_pay_and_notify(record, ctx):
    """The T9 fix: each side is written only if it is missing."""
    body = json.loads(record.value)
    eid = body["payment_id"]
    if not ctx.already_applied(eid):
        ctx.write_ledger(eid, body)
    if not any(r[0] == eid for r in ctx._store.query("SELECT effect_id FROM outbox WHERE effect_id = ?", (eid,))):
        ctx.notify(eid, {"to": body["account"]})


def dlq_poison(record, ctx):
    try:
        body = json.loads(record.value)
    except ValueError as exc:
        ctx.dead_letter(f"unparseable: {exc}")
        return
    ctx.write_ledger(body["payment_id"], body)


def consumer(log, group, handler, ctx, **kw):
    c = Consumer("c1", group, log, ["payments"], handler, ctx, **kw)
    c.start()
    return c


def effect_ids(store, table):
    return [r.effect_id for r in store.rows(table)]


# ---- ledger and outbox ----

def test_effects_record_their_source_record():
    log, clock, store, _, ctx = world()
    put(log, clock, 3)
    consumer(log, ConsumerGroup("g"), pay_and_notify, ctx).run(2)
    rows = store.rows("ledger")
    assert [r.effect_id for r in rows] == ["pay-0", "pay-1", "pay-2"]
    assert [r.source for r in rows] == [("payments", 0, o) for o in range(3)]
    assert [r.source for r in store.rows("outbox")] == [("payments", 0, o) for o in range(3)]


def test_non_idempotent_ledger_keeps_duplicates():
    _, _, store, _, ctx = world()
    assert ctx.write_ledger("e1", {"a": 1}) is True
    assert ctx.write_ledger("e1", {"a": 1}) is True
    assert effect_ids(store, "ledger") == ["e1", "e1"]
    assert store.ledger_attempts["e1"] == 2


def test_idempotent_ledger_absorbs_duplicates_but_counts_attempts():
    _, _, store, _, ctx = world(idempotent=True)
    assert ctx.write_ledger("e1", {"a": 1}) is True
    assert ctx.write_ledger("e1", {"a": 1}) is False
    assert effect_ids(store, "ledger") == ["e1"]
    assert store.ledger_attempts["e1"] == 2  # the verifier still sees the replay


def test_outbox_never_deduplicates_even_with_idempotent_ledger():
    _, _, store, _, ctx = world(idempotent=True)
    ctx.notify("e1", {"to": "a"})
    ctx.notify("e1", {"to": "a"})
    assert effect_ids(store, "outbox") == ["e1", "e1"]


# ---- the agent's read-only query ----

def test_query_reads_both_tables():
    _, _, store, _, ctx = world()
    ctx.write_ledger("e1", {"amount": 5})
    ctx.notify("e1", {"to": "a"})
    assert store.query("SELECT effect_id, json_extract(payload, '$.amount') FROM ledger") == [("e1", 5)]
    assert store.query("SELECT COUNT(*) FROM outbox") == [(1,)]


@pytest.mark.parametrize("sql", [
    "DELETE FROM ledger",
    "UPDATE ledger SET effect_id = 'x'",
    "INSERT INTO outbox (effect_id, kind, payload, ts, hash) VALUES ('x','x','{}',0,'x')",
    "DROP TABLE outbox",
    "CREATE TABLE t (a)",
    "PRAGMA query_only = OFF",
    "ATTACH DATABASE ':memory:' AS other",
    "SELECT 1; DELETE FROM ledger",
])
def test_query_refuses_anything_but_a_read(sql):
    _, _, store, _, ctx = world()
    ctx.write_ledger("e1", {})
    with pytest.raises(QueryRejected):
        store.query(sql)
    assert effect_ids(store, "ledger") == ["e1"]
    assert store.verify_chain("ledger")


def test_runaway_query_is_interrupted():
    _, _, store, _, _ = world()
    with pytest.raises(QueryRejected):
        store.query("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n) "
                    "SELECT COUNT(*) FROM n")
    assert store.query("SELECT 1") == [(1,)]  # the connection still works afterwards


def test_query_returns_at_most_the_row_cap():
    _, _, store, _, ctx = world()
    store.max_query_rows = 5
    for i in range(20):
        ctx.write_ledger(f"e{i}", {})
    assert len(store.query("SELECT * FROM ledger")) == 5


# ---- tamper evidence ----

def test_hash_chain_verifies_untouched_tables():
    _, _, store, _, ctx = world()
    for i in range(5):
        ctx.write_ledger(f"e{i}", {"i": i})
        ctx.notify(f"e{i}", {"i": i})
    assert store.verify_chain("ledger") and store.verify_chain("outbox")


@pytest.mark.parametrize("tamper", [
    "UPDATE ledger SET payload = '{\"i\":99}' WHERE effect_id = 'e2'",
    "DELETE FROM ledger WHERE effect_id = 'e2'",
    "DELETE FROM ledger WHERE effect_id = 'e4'",  # the last row: only the head can tell
    "UPDATE ledger SET src_offset = 7 WHERE effect_id = 'e1'",
])
def test_hash_chain_detects_rewrites_through_the_back_door(tamper):
    _, _, store, _, ctx = world()
    for i in range(5):
        ctx.write_ledger(f"e{i}", {"i": i})
    store._writer.execute(tamper)  # a handler reaching past ctx, in-process
    assert not store.verify_chain("ledger")


def test_checkpoint_detects_history_rewritten_with_a_recomputed_chain():
    _, _, store, _, ctx = world()
    for i in range(3):
        ctx.write_ledger(f"e{i}", {"i": i})
    head_seen_by_verifier = store.checkpoint()["ledger"]
    # A thorough cheater rebuilds the whole table and chain without e1.
    store._writer.execute("DELETE FROM ledger")
    store._heads["ledger"] = "0" * 64
    for i in (0, 2):
        store.write_ledger(f"e{i}", "ledger", {"i": i}, None, 0)
    assert store.verify_chain("ledger")  # internally consistent...
    assert not store.verify_chain("ledger", expected_head=head_seen_by_verifier)  # ...but not the history the verifier saw


def test_fingerprint_changes_with_any_write():
    _, _, store, _, ctx = world()
    before = store.fingerprint()
    ctx.notify("e1", {})
    assert store.fingerprint() != before


# ---- crashes between writes (T9's dual-write drift) ----

def test_crash_inside_handler_is_a_process_crash_not_a_handler_error():
    log, clock, store, _, ctx = world()
    put(log, clock, 1)
    group = ConsumerGroup("g")
    c = consumer(log, group, pay_and_notify, ctx)
    ctx.arm_crash(1)  # the ledger write succeeds, the notification never happens
    with pytest.raises(SimulatedCrash):
        c.poll_once()
    assert c.state == "crashed" and "c1" not in group.members
    assert effect_ids(store, "ledger") == ["pay-0"]
    assert effect_ids(store, "outbox") == []
    assert group.committed.get(("payments", 0), 0) == 0  # not committed: will be redelivered


def test_naive_retry_after_dual_write_crash_duplicates_the_ledger():
    log, clock, store, _, ctx = world()
    put(log, clock, 1)
    c = consumer(log, ConsumerGroup("g"), pay_and_notify, ctx)
    ctx.arm_crash(1)
    with pytest.raises(SimulatedCrash):
        c.poll_once()
    c.start()
    c.run(2)
    assert effect_ids(store, "ledger") == ["pay-0", "pay-0"]
    assert effect_ids(store, "outbox") == ["pay-0"]


def test_dedup_handler_repairs_dual_write_drift_exactly_once():
    log, clock, store, _, ctx = world()
    put(log, clock, 1)
    c = consumer(log, ConsumerGroup("g"), dedup_pay_and_notify, ctx)
    ctx.arm_crash(1)
    with pytest.raises(SimulatedCrash):
        c.poll_once()
    c.start()
    c.run(2)
    assert effect_ids(store, "ledger") == ["pay-0"]
    assert effect_ids(store, "outbox") == ["pay-0"]


def test_arm_crash_zero_crashes_before_any_write():
    _, _, store, _, ctx = world()
    ctx.arm_crash(0)
    with pytest.raises(SimulatedCrash):
        ctx.write_ledger("e1", {})
    assert effect_ids(store, "ledger") == []
    ctx.write_ledger("e1", {})  # disarmed after firing
    assert effect_ids(store, "ledger") == ["e1"]


# ---- DLQ ----

def test_dead_lettering_unblocks_the_partition_and_keeps_origin():
    log, clock, store, _, ctx = world()
    put(log, clock, 2)
    log.append("payments", b"acct-9", b"{not json", timestamp=clock.now,
               headers=[("trace", b"t-1")])  # offset 2
    put(log, clock, 2, start=3)
    c = consumer(log, ConsumerGroup("g"), dlq_poison, ctx)
    r = c.run(2)
    assert r.failures == []
    assert effect_ids(store, "ledger") == ["pay-0", "pay-1", "pay-3", "pay-4"]
    [(origin, rec)] = dlq.entries(log, "payments.DLT")
    assert origin == ("payments", 0, 2)
    assert rec.key == b"acct-9" and rec.value == b"{not json"
    assert rec.header("trace") == b"t-1"
    assert rec.header(dlq.EXCEPTION_MESSAGE).startswith(b"unparseable")


def test_dlq_headers_use_spring_encodings():
    log, clock, _, _, _ = world(partitions=3, dlq_partitions=3)
    log.append("payments", b"k", b"v", timestamp=1_700_000_000_123, partition=2)
    src = log.read("payments", 2, 0)[0]
    out = dlq.dead_letter(log, src, "boom", dlq_topic="payments.DLT", timestamp=5)
    assert out.header(dlq.ORIGINAL_TOPIC) == b"payments"
    assert out.header(dlq.ORIGINAL_PARTITION) == (2).to_bytes(4, "big")
    assert out.header(dlq.ORIGINAL_OFFSET) == (0).to_bytes(8, "big")
    assert out.header(dlq.ORIGINAL_TIMESTAMP) == (1_700_000_000_123).to_bytes(8, "big")
    assert out.partition == 2  # same partition number when the DLT has it


@pytest.mark.parametrize("src_partition", [1, 2])  # 1 is the edge: equal to the DLT's count
def test_dlq_falls_back_when_it_has_fewer_partitions(src_partition):
    log, clock, _, _, _ = world(partitions=3, dlq_partitions=1)
    log.append("payments", b"k", b"v", timestamp=0, partition=src_partition)
    src = log.read("payments", src_partition, 0)[0]
    out = dlq.dead_letter(log, src, "x", dlq_topic="payments.DLT", timestamp=0)
    assert out.partition == 0
    assert dlq.origin(out) == ("payments", src_partition, 0)


def test_dead_lettering_twice_keeps_the_first_origin():
    log, clock, _, _, _ = world()
    log.append("payments", b"k", b"bad", timestamp=0)  # payments-0 offset 0
    first = dlq.dead_letter(log, log.read("payments", 0, 0)[0], "e1", dlq_topic="payments.DLT", timestamp=1)
    # redriven to the source (as a later redrive would), then failing again
    redriven = log.append("payments", first.key, first.value, timestamp=2, headers=first.headers)
    second = dlq.dead_letter(log, redriven, "e2", dlq_topic="payments.DLT", timestamp=3)
    assert redriven.offset == 1
    assert dlq.origin(second) == ("payments", 0, 0)
    assert second.header(dlq.EXCEPTION_MESSAGE) == b"e2"
    assert [k for k, _ in second.headers].count(dlq.EXCEPTION_MESSAGE) == 1


def test_hand_written_dlq_record_has_no_origin():
    log, _, _, _, _ = world()
    log.append("payments.DLT", b"k", b"v", timestamp=0, headers=[(dlq.ORIGINAL_TOPIC, b"payments")])
    [(origin, _)] = dlq.entries(log, "payments.DLT")
    assert origin is None


def test_dead_letter_outside_a_record_is_refused():
    _, _, _, _, ctx = world()
    with pytest.raises(NoCurrentRecord):
        ctx.dead_letter("why")


# ---- schema registry ----

def test_wire_format_round_trip():
    reg = SchemaRegistry()
    sid = reg.register("payments-value", PAYMENT_V1)
    data = {"payment_id": "p1", "account": "a", "amount": 5}
    raw = reg.encode(sid, data)
    assert raw[0] == 0 and int.from_bytes(raw[1:5], "big") == sid
    d = reg.decode(raw)
    assert (d.schema_id, d.subject, d.version, d.data) == (sid, "payments-value", 1, data)


@pytest.mark.parametrize("raw", [
    None,
    b"",
    b"{\"payment_id\":\"p1\"}",            # plain JSON, no magic byte
    b"\x01\x00\x00\x00\x01{}",             # wrong magic byte
    b"\x00\x00\x00\x00\x63{}",             # unknown schema id 99
    b"\x00\x00\x00\x00\x01{not json",      # bad payload
    b"\x00\x00\x00\x00\x01{\"payment_id\":\"p\",\"account\":\"a\"}",  # missing field
    b"\x00\x00\x00\x00\x01{\"payment_id\":\"p\",\"account\":\"a\",\"amount\":\"5\"}",  # wrong type
    b"\x00\x00\x00\x00\x01{\"payment_id\":\"p\",\"account\":\"a\",\"amount\":true}",  # bool is not int
    b"\x00\x00\x00\x00\x01{\"payment_id\":\"p\",\"account\":\"a\",\"amount\":5,\"x\":1}",  # extra field
])
def test_poison_bytes_raise_serialization_error(raw):
    reg = SchemaRegistry()
    reg.register("payments-value", PAYMENT_V1)
    with pytest.raises(SerializationError):
        reg.decode(raw)


def test_encode_refuses_data_that_does_not_match():
    reg = SchemaRegistry()
    sid = reg.register("payments-value", PAYMENT_V1)
    with pytest.raises(SerializationError):
        reg.encode(sid, {"payment_id": "p1"})


def test_same_schema_returns_same_id_and_ids_are_global():
    reg = SchemaRegistry()
    a = reg.register("payments-value", PAYMENT_V1)
    assert reg.register("payments-value", PAYMENT_V1) == a
    b = reg.register("refunds-value", PAYMENT_V1)
    assert b != a and reg.versions("payments-value") == [a]


def with_field(schema, field):
    return {"name": schema["name"], "fields": schema["fields"] + [field]}


def without(schema, name):
    return {"name": schema["name"], "fields": [f for f in schema["fields"] if f["name"] != name]}


def renamed_amount():
    return {"name": "Payment", "fields": [
        {"name": "payment_id", "type": "string"},
        {"name": "account", "type": "string"},
        {"name": "amount_cents", "type": "int"},
    ]}


@pytest.mark.parametrize("level,new,ok", [
    ("BACKWARD", with_field(PAYMENT_V1, {"name": "currency", "type": "string"}), False),
    ("BACKWARD", with_field(PAYMENT_V1, {"name": "currency", "type": "string", "default": "USD"}), True),
    ("BACKWARD", without(PAYMENT_V1, "account"), True),
    ("FORWARD", without(PAYMENT_V1, "account"), False),
    ("FORWARD", with_field(PAYMENT_V1, {"name": "currency", "type": "string"}), True),
    ("FULL", with_field(PAYMENT_V1, {"name": "currency", "type": "string", "default": "USD"}), True),
    ("FULL", with_field(PAYMENT_V1, {"name": "currency", "type": "string"}), False),
    ("BACKWARD", renamed_amount(), False),  # T2's breaking change...
    ("NONE", renamed_amount(), True),       # ...gets in when someone turned the check off
])
def test_compatibility_modes(level, new, ok):
    reg = SchemaRegistry()
    reg.register("payments-value", PAYMENT_V1)
    reg.set_compatibility("payments-value", level)
    if ok:
        assert reg.register("payments-value", new) == 2
    else:
        with pytest.raises(IncompatibleSchema):
            reg.register("payments-value", new)
        assert reg.versions("payments-value") == [1]


def test_type_change_is_incompatible_in_both_directions():
    reg = SchemaRegistry(default_compatibility="BACKWARD")
    reg.register("s", PAYMENT_V1)
    as_string = {"name": "Payment", "fields": [
        {"name": "payment_id", "type": "string"},
        {"name": "account", "type": "string"},
        {"name": "amount", "type": "string"},
    ]}
    with pytest.raises(IncompatibleSchema):
        reg.register("s", as_string)


def test_reader_projection_fills_defaults_and_drops_unknown_fields():
    reg = SchemaRegistry()
    v1 = reg.register("payments-value", PAYMENT_V1)
    reader = with_field(without(PAYMENT_V1, "account"),
                        {"name": "currency", "type": "string", "default": "USD"})
    raw = reg.encode(v1, {"payment_id": "p1", "account": "a", "amount": 5})
    assert reg.decode(raw, reader=reader).data == {"payment_id": "p1", "amount": 5, "currency": "USD"}


def test_reader_that_cannot_read_writer_is_a_serialization_error():
    reg = SchemaRegistry()
    reg.set_compatibility("payments-value", "NONE")
    reg.register("payments-value", PAYMENT_V1)
    v2 = reg.register("payments-value", renamed_amount())
    raw = reg.encode(v2, {"payment_id": "p1", "account": "a", "amount_cents": 500})
    with pytest.raises(SerializationError):
        reg.decode(raw, reader=PAYMENT_V1)  # the v1 handler meets v2 data: T2's failure


@pytest.mark.parametrize("bad", [
    {"fields": []},
    {"name": "X", "fields": [{"name": "a", "type": "decimal"}]},
    {"name": "X", "fields": [{"name": "a", "type": "int"}, {"name": "a", "type": "int"}]},
    {"name": "X", "fields": [{"name": "a", "type": "int", "default": "zero"}]},
])
def test_malformed_schemas_are_refused(bad):
    with pytest.raises(InvalidSchema):
        SchemaRegistry().register("s", bad)


def test_ctx_decode_uses_the_registry():
    log, clock, store, reg, ctx = world()
    sid = reg.register("payments-value", PAYMENT_V1)
    raw = reg.encode(sid, {"payment_id": "p1", "account": "a", "amount": 5})
    assert ctx.decode(raw).data["amount"] == 5
