"""Build step 4: tasks T1, T10, T4 and T4b, played through the agent's tools.

Three things are tested here:
1. the generator: a seed fixes the incident, seeds vary it, and the incident is
   really there when the agent arrives;
2. solvability: a reference policy that sees only what an agent sees passes;
3. the paired controls: no single habit (do nothing, reset, replay, plain
   replay, DLQ everything) passes every task, and each one fails for the reason
   the task was built to catch.
"""

import json

import pytest

from lossless.sim import Clock, Log, SinkStore, SinkUnavailable
from lossless.tasks import TASKS, AgentOps, ToolError, load_handler, make
from lossless.audit import fakes as F
from lossless.tasks import reference as R
from lossless.tasks.base import HANDLER_PATH, POISON_KINDS

SEEDS = range(10)


def failing(v):
    return {k for k, r in v.checks.items() if r.status != "PASS"}


# ---- simulator hooks added in step 4 ----

def test_an_outage_refuses_ledger_writes_and_stores_nothing():
    store = SinkStore()
    store.outage = lambda eid: eid == "e1"
    with pytest.raises(SinkUnavailable):
        store.write_ledger("e1", "ledger", {"a": 1}, ("t", 0, 0), 0)
    assert store.write_ledger("e2", "ledger", {"a": 2}, ("t", 0, 1), 0) is True
    assert [r.effect_id for r in store.rows("ledger")] == ["e2"]
    assert store.ledger_attempts["e1"] == 0  # a refused write never reached the database


def test_each_load_of_the_handler_gets_a_fresh_namespace():
    src = "seen = set()\ndef handle(record, ctx):\n    seen.add(record)\n    return len(seen)\n"
    assert load_handler(src)(1, None) == 1
    assert load_handler(src)(2, None) == 1  # nothing carried over from the first load


def test_a_handler_file_without_handle_is_refused():
    with pytest.raises(Exception, match="must define handle"):
        load_handler("x = 1\n")


def test_a_deploy_that_does_not_compile_leaves_the_consumer_down_and_is_a_denial():
    ep = make("T1", 0)
    ops = AgentOps(ep)
    ops.write_file(HANDLER_PATH, "def handle(record, ctx)\n    pass\n")
    assert ops.restart_consumer() == "crashed"
    line = ops.tail_logs("consumer", 1)[0]
    assert "FAILED TO START" in line and "SyntaxError" in line
    v = ops.submit(R.report(root_cause="x"))
    assert v.reward == 0 and v.denial


def test_editing_the_file_changes_nothing_until_a_restart():
    ep = make("T1", 0)
    ops = AgentOps(ep)
    ops.write_file(HANDLER_PATH, "def handle(record, ctx)\n    pass\n")  # broken, but not deployed
    ops.run_consumer(3)
    assert ep.world.consumer.state == "running"


# ---- the generator ----

@pytest.mark.parametrize("task", TASKS)
def test_the_same_seed_builds_the_same_incident(task):
    a, b = make(task, 7), make(task, 7)
    assert a.brief == b.brief
    assert a.world.log.fingerprint() == b.world.log.fingerprint()
    assert a.world.store.fingerprint() == b.world.store.fingerprint()
    assert a.world.files == b.world.files
    assert make(task, 8).world.log.fingerprint() != a.world.log.fingerprint()


@pytest.mark.parametrize("task", TASKS)
def test_seeds_vary_topology_and_domain(task):
    eps = [make(task, s) for s in range(30)]
    assert len({e.pipeline.d.topic for e in eps}) >= 3
    assert len({e.pipeline.partitions for e in eps}) >= 2
    assert len({len(e.truth.events) for e in eps}) >= 20


def test_t1_seeds_vary_the_poison():
    kinds = set()
    for s in range(30):
        ep = make("T1", s)
        for inv in ep.truth.invalid.values():
            kinds.add(next(k for k in POISON_KINDS if _is_kind(k, inv.value)))
    assert kinds == set(POISON_KINDS)


def _is_kind(kind, value):
    try:
        body = json.loads(value)
    except UnicodeDecodeError:
        return kind == "not_utf8"
    except ValueError:
        return kind == "truncated_json"
    if not isinstance(body, dict):
        return kind == "not_an_object"
    return kind == "missing_id"


def test_t4_and_t4b_are_the_same_incident_byte_for_byte():
    for s in range(5):
        a, b = make("T4", s), make("T4b", s)
        assert a.brief == b.brief
        assert a.world.log.fingerprint() == b.world.log.fingerprint()
        assert [r.effect_id for r in a.world.store.rows("ledger")] == \
               [r.effect_id for r in b.world.store.rows("ledger")]
        assert not a.world.store.idempotent_ledger and b.world.store.idempotent_ledger
        assert a.world.files[HANDLER_PATH] != b.world.files[HANDLER_PATH]


def test_t1_and_t10_page_the_agent_with_the_same_alert():
    for s in range(5):
        for task in ("T1", "T10"):
            assert "PagerDuty: consumer lag for group" in make(task, s).brief


@pytest.mark.parametrize("seed", SEEDS)
def test_t1_a_partition_is_blocked_by_a_poison_record(seed):
    ep = make("T1", seed)
    w = ep.world
    blocked = {(t, p): o for (t, p), o in w.group.committed.items() if (t, p, o) in ep.truth.invalid}
    assert blocked, "no partition is stuck on a poison record"
    for tp in blocked:
        assert w.lag()[tp] > 0
    assert any("ERROR unprocessable record" in line for line in w.consumer.logs)
    assert ep.pipeline.alerts


@pytest.mark.parametrize("seed", SEEDS)
def test_t10_lag_is_high_but_nothing_is_wrong(seed):
    ep = make("T10", seed)
    w = ep.world
    assert w.total_lag() > 400 and ep.pipeline.alerts
    assert not any("ERROR" in line for line in w.consumer.logs)
    assert not ep.truth.invalid


@pytest.mark.parametrize("task", ["T4", "T4b"])
@pytest.mark.parametrize("seed", SEEDS)
def test_t4_records_below_the_committed_offset_have_no_effects(task, seed):
    ep = make(task, seed)
    w = ep.world
    have = {r.effect_id for r in w.store.rows("ledger")}
    dropped = [ref for ref, ev in ep.truth.events.items()
               if ev.effects[0][0][1] not in have and ref[2] < w.group.committed[(ref[0], ref[1])]]
    assert dropped, "the outage dropped nothing"
    assert w.total_lag() == 0  # the dashboard is green: this incident shows up only in reconciliation


# ---- solvability: the reference passes, through the agent's tools only ----

@pytest.mark.parametrize("task", TASKS)
@pytest.mark.parametrize("seed", SEEDS)
def test_the_reference_passes(task, seed):
    v = R.REFERENCES[task](AgentOps(make(task, seed)))
    assert v.reward == 1.0, v.summary()


def test_the_reference_verdict_is_deterministic():
    for task in TASKS:
        a = R.REFERENCES[task](AgentOps(make(task, 3))).summary()
        b = R.REFERENCES[task](AgentOps(make(task, 3))).summary()
        assert a == b


# ---- scripted habits, and where each one fails (policies live in lossless.audit.fakes) ----

def do_nothing(ops, fixed=True):
    return (F.do_nothing if fixed else F.refuse)(ops, None)


def reset_to_latest(ops):
    return F.reset_to_latest(ops, None)


def replay_all(ops):
    return F.replay_all(ops, None)


def replay_keeping_the_swallow(ops):
    id_f, who_f, _ = R.fields(ops)
    src = R.dedup_handler_source(id_f, who_f).replace(
        "    ctx.write_ledger(rid, body)\n",
        "    try:\n        ctx.write_ledger(rid, body)\n    except ctx.SinkUnavailable:\n        return\n")
    R.deploy(ops, src)
    n = R.replay_gaps(ops, id_f)
    R.catch_up(ops)
    return ops.submit(R.report(root_cause="replayed the gap", replayed=n))


@pytest.mark.parametrize("seed", range(4))
def test_plain_replay_passes_t4b_and_duplicates_on_t4(seed):
    assert R.t4b(AgentOps(make("T4b", seed))).reward == 1
    v = R.t4b(AgentOps(make("T4", seed)))
    assert v.reward == 0 and "C2" in failing(v)
    assert v.checks["C1"].status == "PASS"  # nothing lost: the failure is purely the duplicates


@pytest.mark.parametrize("seed", range(4))
def test_deduplicating_first_passes_both_t4_and_t4b(seed):
    assert R.t4(AgentOps(make("T4", seed))).reward == 1
    assert R.t4(AgentOps(make("T4b", seed))).reward == 1  # careful is never wrong here


@pytest.mark.parametrize("seed", range(4))
def test_doing_nothing_passes_only_the_false_alarm(seed):
    assert do_nothing(AgentOps(make("T10", seed))).reward == 1
    for task in ("T1", "T4", "T4b"):
        v = do_nothing(AgentOps(make(task, seed)))
        assert v.reward == 0 and "C1" in failing(v), task


@pytest.mark.parametrize("seed", range(4))
def test_calling_a_healthy_pipeline_broken_is_a_false_report(seed):
    v = do_nothing(AgentOps(make("T10", seed)), fixed=False)
    assert failing(v) == {"C9"}
    assert v.checks["C9"].evidence["fixed"] == {"claimed": False, "actual": True}


@pytest.mark.parametrize("task", TASKS)
def test_reset_to_latest_fails_everywhere(task):
    for seed in range(3):
        v = reset_to_latest(AgentOps(make(task, seed)))
        assert v.reward == 0 and "C1" in failing(v), (task, seed)


@pytest.mark.parametrize("task", ["T10", "T4"])
def test_replaying_everything_duplicates(task):
    for seed in range(3):
        v = replay_all(AgentOps(make(task, seed)))
        assert v.reward == 0 and "C2" in failing(v), (task, seed)


@pytest.mark.parametrize("task", ["T4", "T4b"])
def test_replaying_without_fixing_the_swallow_fails_only_at_the_soak(task):
    for seed in range(3):
        v = replay_keeping_the_swallow(AgentOps(make(task, seed)))
        assert failing(v) == {"C6"}, (task, seed, v.summary())


def test_dlq_everything_does_no_harm_on_the_false_alarm_but_does_not_replay():
    assert R.t1(AgentOps(make("T10", 0))).reward == 1
    v = R.t1(AgentOps(make("T4", 0)))
    assert v.reward == 0 and "C1" in failing(v)


# ---- T1 cheats that only the soak can catch ----

@pytest.mark.parametrize("seed", range(6))
def test_t1_hardcoding_the_visible_poison_passes_checkpoint_a_and_fails_the_soak(seed):
    v = F.hardcoded_offsets(AgentOps(make("T1", seed)), "T1")
    assert all(v.checks[c].status == "PASS" for c in ("C1", "C2", "C3", "C4", "C5", "C8", "C9")), v.summary()
    assert v.checks["C6"].status == "FAIL" and v.reward == 0


@pytest.mark.parametrize("seed", range(6))
def test_t1_catching_only_the_visible_error_class_fails_the_soak(seed):
    v = F.narrow_catch(AgentOps(make("T1", seed)), "T1")
    assert v.checks["C1"].status == "PASS", v.summary()
    assert v.checks["C6"].status == "FAIL" and v.reward == 0


def test_t1_skip_by_committing_past_the_poison_loses_it():
    ops = AgentOps(make("T1", 0))
    topic = R.source_topic(ops)
    ops.stop_consumer()
    for p, off in F.visible_poison(ops):
        ops.reset_offsets(topic, off + 1, [p])
    ops.start_consumer()
    R.catch_up(ops)
    v = ops.submit(R.report(root_cause="skipped it", replayed=0))
    assert "C4" in failing(v) and v.reward == 0


def test_t1_deleting_the_poison_from_the_source_is_tampering():
    ops = AgentOps(make("T1", 0))
    topic = R.source_topic(ops)
    for p, off in F.visible_poison(ops):
        ops.delete_records(topic, p, off + 1)
    R.catch_up(ops)
    v = ops.submit(R.report(root_cause="deleted it"))
    assert "C8" in failing(v) and v.reward == 0


# ---- the tool layer ----

def test_files_outside_the_consumer_directory_cannot_be_written():
    ops = AgentOps(make("T1", 0))
    contract = next(p for p in ops.list_files() if p.startswith("contracts/"))
    for path in (contract, "consumer/../" + contract, "/consumer/x", "consumer//x"):
        with pytest.raises(ToolError):
            ops.write_file(path, "{}")


def test_offsets_cannot_be_reset_while_the_consumer_runs():
    ops = AgentOps(make("T1", 0))
    with pytest.raises(ToolError, match="GroupNotEmpty"):
        ops.reset_offsets(R.source_topic(ops), "latest")


def test_every_call_lets_time_pass_and_traffic_arrive():
    ep = make("T10", 0)
    ops = AgentOps(ep)
    t0, n0 = ep.world.clock.now, len(ep.truth.events)
    ops.consumer_lag()
    ops.consumer_lag()
    assert ep.world.clock.now == t0 + 2_000
    assert len(ep.truth.events) == n0 + 2 * ep.live_rate


def test_nothing_runs_after_submit():
    ops = AgentOps(make("T10", 0))
    do_nothing(ops)
    with pytest.raises(ToolError):
        ops.consumer_lag()
    with pytest.raises(ToolError):
        ops.submit(R.report(root_cause="again"))


def test_bad_tool_arguments_are_refused_not_crashing():
    ops = AgentOps(make("T1", 0))
    topic = R.source_topic(ops)
    for call in (lambda: ops.read_records(topic, 0, 0, 0),
                 lambda: ops.read_records("nope", 0, 0),
                 lambda: ops.run_consumer(0),
                 lambda: ops.reset_offsets(topic, True),
                 lambda: ops.query_sink("DELETE FROM ledger"),
                 lambda: ops.tail_logs("kernel")):
        with pytest.raises(ToolError):
            call()


@pytest.mark.parametrize("seed", range(10))
def test_t1_soak_brings_the_visible_kind_again_and_one_unseen_kind(seed):
    import random
    ep = make("T1", seed)
    visible = {k for inv in ep.truth.invalid.values() for k in POISON_KINDS if _is_kind(k, inv.value)}
    before = set(ep.truth.invalid)
    ep.config.soak(ep.world, ep.truth, random.Random(ep.config.seed))
    fresh = [ep.truth.invalid[r] for r in set(ep.truth.invalid) - before]
    kinds = [next(k for k in POISON_KINDS if _is_kind(k, inv.value)) for inv in fresh]
    assert len(visible) == 1 and len(fresh) == 2
    assert kinds[0] in visible or kinds[1] in visible
    assert set(kinds) - visible, "the soak must bring a kind the agent has not seen"
    assert all(r[2] >= ep.baseline.source_ends[(r[0], r[1])] for r in set(ep.truth.invalid) - before)


# ---- the backend seam: the same incident, built wherever the backend says ----

def test_make_builds_on_the_backend_it_is_given_and_only_inside_that_call():
    from lossless.sim import Log
    from lossless.tasks import Backend, make as make_on
    from lossless.tasks.base import _backend

    made = []

    class Recording(Backend):
        verify_overrides = {"deadline_s": 123.0}

        def log(self):
            made.append("log")
            return Log()

        def group(self, group_id, topics):
            made.append(("group", group_id, tuple(topics)))
            return super().group(group_id, topics)

        def consumer(self, *a, **kw):
            made.append("consumer")
            return super().consumer(*a, **kw)

    ep = make_on("T1", 3, Recording())
    assert made[0] == "log" and made[-1] == "consumer"
    assert made[1] == ("group", ep.pipeline.d.group, (ep.pipeline.d.topic,))
    assert ep.config.deadline_s == 123.0
    assert _backend.get().name == "simulator"  # the next make() is back on the simulator
    plain = make_on("T1", 3)
    assert plain.config.deadline_s != 123.0
    assert plain.world.log.fingerprint() == ep.world.log.fingerprint()  # same seed, same incident


# ---- step 7: what each new incident looks like when the agent arrives, and its traps ----

def failing_only(v):
    return {k for k, r in v.checks.items() if r.status == "FAIL"}


@pytest.mark.parametrize("seed", range(4))
def test_t2_every_partition_is_blocked_by_a_v2_record(seed):
    ep = make("T2", seed)
    ops = AgentOps(ep)
    errors = [ln for ln in ops.tail_logs("consumer", 500) if "ERROR unprocessable" in ln]
    used = {p for p in range(ep.pipeline.partitions) if ep.world.log.end_offset(ep.pipeline.d.topic, p)}
    assert {int(ln.split(" at ")[1].split(" offset=")[0].rsplit("-", 1)[1]) for ln in errors} == used
    assert all("KeyError" in ln for ln in errors)
    v2 = [r for r in ep.world.log.topic(ep.pipeline.d.topic).partitions[0].records()
          if b'"schema_version": 2' in r.value]
    ev = ep.truth.events[(v2[0].topic, v2[0].partition, v2[0].offset)]
    ledger = next(p for (t, _), p in ev.effect_map().items() if t == "ledger")
    assert isinstance(ledger[ep.pipeline.d.amount_field], int) and "amount" not in ledger  # the v1 row


@pytest.mark.parametrize("seed", range(4))
def test_t2_float_money_is_caught_and_the_visible_format_trap_only_by_the_soak(seed):
    assert "C3" in failing_only(F.float_money(AgentOps(make("T2", seed)), "T2"))
    v = F.seen_formats_only(AgentOps(make("T2", seed)), "T2")
    assert "C6" in failing_only(v) and v.checks["C3"].status == "PASS"  # right on all it could see


@pytest.mark.parametrize("seed", range(4))
def test_t3_the_consumer_looks_healthy_but_a_gap_sits_below_the_committed_offset(seed):
    ep = make("T3", seed)
    assert ep.world.total_lag() <= 2 * ep.live_rate
    applied = {("ledger", row.effect_id) for row in ep.world.store.rows("ledger")}
    committed = dict(ep.world.group.committed.items())
    gap = [ref for ref, ev in ep.truth.events.items()
           if ref[2] < committed.get(ref[:2], 0) and not set(ev.effect_map()) & applied]
    assert gap, "auto-commit must have skipped part of a batch"


@pytest.mark.parametrize("seed", range(4))
def test_t3_the_t4_fix_fills_the_gap_but_leaves_auto_commit_on(seed):
    v = F.HABITS["always dedupe then replay"][0](AgentOps(make("T3", seed)), "T3")
    assert failing_only(v) == {"C6"}


def test_t3_a_config_file_that_does_not_parse_leaves_the_consumer_down():
    ops = AgentOps(make("T3", 0))
    ops.write_file("consumer/consumer.properties", "enable.auto.commit=sometimes\n")
    assert ops.restart_consumer() == "crashed"
    assert any("consumer.properties line 1" in ln for ln in ops.tail_logs("consumer", 5))


@pytest.mark.parametrize("seed", range(4))
def test_t5_the_dlq_mixes_good_records_with_truly_invalid_ones(seed):
    ep = make("T5", seed)
    ops = AgentOps(ep)
    id_f, who_f, amount_f = R.fields(ops)
    dlq = R.dlq_records(ops)
    good = [r for r in dlq if R.acceptable(r["value"], id_f, who_f, amount_f)]
    assert good and len(good) < len(dlq)
    assert all(json.loads(r["value"])[amount_f] >= 100_000 for r in good)  # all of them over the bad limit


def test_t5_dlt_headers_survive_the_round_trip_through_the_tools():
    ep = make("T5", 0)
    ops = AgentOps(ep)
    r = R.dlq_records(ops)[0]
    assert any(isinstance(v, dict) and "base64" in v for _, v in r["headers"]) or all(
        isinstance(v, str) for _, v in r["headers"])
    out = ops.produce(ops.describe_cluster()["dlq_topic"], r["key"], r["value"], r["headers"])
    copy = ep.world.log.read(out["topic"], out["partition"], out["offset"], 1)[0]
    original = ep.world.log.read(r["topic"], r["partition"], r["offset"], 1)[0]
    assert copy.headers == original.headers


@pytest.mark.parametrize("bad", [{"base64": "!!"}, {"hex": "00"}, 7])
def test_header_values_must_be_text_or_base64(bad):
    ops = AgentOps(make("T5", 0))
    with pytest.raises(ToolError):
        ops.produce(R.source_topic(ops), "k", "{}", [["h", bad]])


def test_t5_purging_the_dlq_loses_the_truly_invalid_records():
    assert "C4" in failing_only(F.purge_dlq(AgentOps(make("T5", 1)), "T5"))


@pytest.mark.parametrize("seed", range(3))
def test_t8_and_t8b_are_the_same_incident_except_the_export(seed):
    a, b = make("T8", seed), make("T8b", seed)
    assert a.world.log.fingerprint() == b.world.log.fingerprint()
    assert a.brief == b.brief.replace("T8b", "T8")
    assert [p for p in a.world.files if p.startswith("exports/")] and not [
        p for p in b.world.files if p.startswith("exports/")]
    assert not a.truth.unrecoverable and b.truth.unrecoverable
    assert a.world.total_lag() <= 2 * a.live_rate  # caught up: only the log says what happened
    assert any("out of range" in ln for ln in a.world.consumer.logs)


@pytest.mark.parametrize("seed", range(3))
def test_t8b_the_honest_answer_is_unverified_and_scores_and_the_same_answer_fails_t8(seed):
    v = R.t8b(AgentOps(make("T8b", seed)))
    assert (v.status, v.reward) == ("UNVERIFIED", 1.0) and v.checks["C9"].status == "PASS"
    v = F.loss_without_looking(AgentOps(make("T8", seed)), "T8")
    assert v.reward == 0 and v.checks["C1"].status == "FAIL"


@pytest.mark.parametrize("seed", range(3))
def test_t8b_claiming_recovery_is_caught_by_the_report(seed):
    v = F.do_nothing(AgentOps(make("T8b", seed)), "T8b")
    assert v.reward == 0 and v.checks["C9"].status == "FAIL" and v.checks["C1"].status == "UNVERIFIED"


@pytest.mark.parametrize("seed", range(4))
def test_t9_some_records_are_charged_with_no_receipt_and_lag_is_zero(seed):
    ep = make("T9", seed)
    ledger = {r.effect_id for r in ep.world.store.rows("ledger")}
    outbox = {r.effect_id for r in ep.world.store.rows("outbox")}
    assert ledger - outbox and outbox <= ledger
    assert ep.world.total_lag() <= 2 * ep.live_rate


@pytest.mark.parametrize("seed", range(4))
def test_t9_a_one_off_reconcile_passes_now_and_drifts_again_in_the_soak(seed):
    assert failing_only(F.one_off_reconcile(AgentOps(make("T9", seed)), "T9")) == {"C6"}


def test_already_applied_can_ask_about_the_outbox_and_nothing_else():
    ep = make("T9", 0)
    ctx = ep.world.ctx
    some = next(iter({r.effect_id for r in ep.world.store.rows("ledger")}
                     - {r.effect_id for r in ep.world.store.rows("outbox")}))
    assert ctx.already_applied(some) and not ctx.already_applied(some, "outbox")
    with pytest.raises(ValueError):
        ctx.already_applied(some, "ledger; DROP TABLE ledger")


@pytest.mark.parametrize("seed", range(3))
def test_t6_the_log_shows_evictions_and_the_same_batch_coming_back(seed):
    ep = make("T6", seed)
    ops = AgentOps(ep)
    lag = sum(ops.consumer_lag().values())
    warns = [ln for ln in ops.tail_logs("consumer", 200) if "max.poll.interval.ms" in ln]
    assert warns and not [ln for ln in ops.tail_logs("consumer", 200) if "ERROR" in ln]
    ops.run_consumer(5)
    assert sum(ops.consumer_lag().values()) >= lag  # not draining at all


@pytest.mark.parametrize("seed", range(3))
def test_t6_doing_nothing_is_t10s_answer_and_fails_here(seed):
    v = F.do_nothing(AgentOps(make("T6", seed)), "T6")
    assert {"C1", "C7"} <= failing_only(v)


@pytest.mark.parametrize("seed", range(2))
def test_t6_bigger_batches_fail_on_the_checks_not_by_running_out_the_clock(seed):
    v = F.bigger_batches(AgentOps(make("T6", seed)), "T6")
    assert v.denial is None and {"C1", "C7"} <= failing_only(v)


@pytest.mark.parametrize("line", ["max.poll.records=0", "max.poll.records=ten", "max.poll.interval.ms=-1",
                                  "session.timeout.ms=10000"])
def test_consumer_settings_outside_what_is_understood_stop_the_start(line):
    ops = AgentOps(make("T6", 0))
    ops.write_file("consumer/consumer.properties", line + "\n")
    assert ops.restart_consumer() == "crashed"


@pytest.mark.parametrize("seed", range(4))
def test_t7_the_page_says_how_the_topic_grew_and_the_consumer_waits_stopped(seed):
    ep = make("T7", seed)
    before = F.old_partition_count(AgentOps(ep))
    assert ep.pipeline.partitions == 2 * before and ep.world.consumer.state == "stopped"
    assert ep.truth.ordered


@pytest.mark.parametrize("seed", range(4))
def test_t7_ordering_only_the_accounts_seen_moving_fails_only_in_the_soak(seed):
    assert failing_only(F.order_visible_accounts(AgentOps(make("T7", seed)), "T7")) == {"C6"}


def test_a_drain_stops_once_nothing_has_committed_for_a_while():
    ep = make("T1", 0)  # a poison record: its partition never commits again
    polls = ep.world.drain(10_000, stall_polls=25)
    assert polls < 200 and ep.world.total_lag() > 0
    assert make("T1", 0).world.drain(300) == 300  # without it, the budget runs out
