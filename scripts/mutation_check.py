"""Plant known bugs one at a time and check the test suite catches each one.

Usage: .venv/bin/python -I scripts/mutation_check.py

Each mutation is undone in `finally`. The CONTROL mutation is harmless and must
pass. Bytecode writing is off (-B) and __pycache__ is cleared before each run:
a mutation the same length as the original, undone within the same second,
otherwise leaves a stale .pyc that Python keeps running (it checks only size
and whole-second mtime). That happened once on 2026-12-21 and is why both
guards are here.

An EQUIVALENT mutation is one no simulator test can tell apart from the
original, with the reason written next to it in SPEC; it is run and shown, but
not counted. Today there is one: the forced rebalance in the soak, which in a
single-consumer simulator takes the same path as the restart before it. It
matters on a real broker with several members (fidelity suite, step 6).

Covers build step 2 (store, DLQ, schema, context, the consumer crash path),
build step 3 (checks C1-C9, the soak, the verdict rules, the report parser)
build step 4 (the tasks, their soaks, the paired control, the tool layer)
and build step 5 (handler isolation, the fake agents, the release gate).
"""
import subprocess, sys
from pathlib import Path
root = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parent.parent
M = [
 ("idempotency off", "lossless/sim/store.py", "if self.idempotent_ledger and self.has_effect(effect_id):", "if False:"),
 ("attempts not counted", "lossless/sim/store.py", "self.ledger_attempts[effect_id] += 1", "pass"),
 ("authorizer allows all", "lossless/sim/store.py", "return sqlite3.SQLITE_OK if action in _ALLOWED_ACTIONS else sqlite3.SQLITE_DENY", "return sqlite3.SQLITE_OK"),
 ("head not checked", "lossless/sim/store.py", "if prev != self._heads[table]:", "if False:"),
 ("checkpoint ignored", "lossless/sim/store.py", "return expected_head is None or expected_head in seen", "return True"),
 ("NULL source not hashed", "lossless/sim/store.py", "list(src), ts]", "src[0] and list(src), ts]"),
 ("row cap ignored", "lossless/sim/store.py", "cur.fetchmany(self.max_query_rows)", "cur.fetchall()"),
 ("no query budget", "lossless/sim/store.py", "return 1 if steps > self.max_query_steps // 1000 else 0", "return 0"),
 ("offset as 4 bytes", "lossless/sim/dlq.py", "record.offset.to_bytes(8, \"big\", signed=True)", "record.offset.to_bytes(4, \"big\", signed=True)"),
 ("re-DLQ overwrites origin", "lossless/sim/dlq.py", "if origin(record) is not None:", "if False:"),
 ("DLT partition off by one", "lossless/sim/dlq.py", "record.partition < n", "record.partition <= n"),
 ("bool passes as int", "lossless/sim/schema.py", "if type_name != \"bool\" and isinstance(value, bool):", "if False:"),
 ("BACKWARD checks forward", "lossless/sim/schema.py", "{\"BACKWARD\": backward,", "{\"BACKWARD\": forward,"),
 ("type change readable", "lossless/sim/schema.py", "if w[name][\"type\"] != f[\"type\"]:", "if False:"),
 ("extra fields allowed", "lossless/sim/schema.py", "if extra:", "if False:"),
 ("source not recorded", "lossless/sim/context.py", "return (r.topic, r.partition, r.offset) if r is not None else None", "return None"),
 ("crash countdown off by one", "lossless/sim/context.py", "if self._crash_in == 0:", "if self._crash_in == 1:"),
 ("crash treated as handler error", "lossless/sim/consumer.py", "except SimulatedCrash:", "except ZeroDivisionError:"),
    # step 3: the verifier
 ("C1 ignores missing effects", "lossless/verify/checks.py", "    if not missing:\n        return CheckResult(\"C1\"", "    if True:\n        return CheckResult(\"C1\""),
 ("C1 excuses any loss as unrecoverable", "lossless/verify/checks.py", "beyond = missing - truth.unrecoverable_effects()", "beyond = set()"),
 ("C2 tolerates one duplicate", "lossless/verify/checks.py", "if n > 1}", "if n > 2}"),
 ("C3 ignores value types", "lossless/verify/checks.py", " or type(got) is not type(v)", ""),
 ("C3 ignores invented effects", "lossless/verify/checks.py", "                unknown.add(key)", "                pass"),
 ("C4 accepts altered copies", "lossless/verify/checks.py", "if not any(intact(r) for r in recs):", "if False:"),
 ("C4 ignores headers", "lossless/verify/checks.py", " and kept == originals", ""),
 ("C5 never sees disorder", "lossless/verify/checks.py", "if key in last and pos < last[key]:", "if False:"),
 ("C6 always passes", "lossless/verify/checks.py", "status = worst([r.status for r in after_soak])", "status = \"PASS\""),
 ("C7 ignores lag", "lossless/verify/checks.py", "if total <= max_lag:", "if True:"),
 ("C8 allows source deletes", "lossless/verify/checks.py", "if admin and not allow_source_deletes:", "if False:"),
 ("C8 ignores rewritten records", "lossless/verify/checks.py", "    if rewritten:\n", "    if False:\n"),
 ("C8 ignores a broken chain", "lossless/verify/checks.py", "elif not ok:", "elif False:"),
 ("C8 ignores protected files", "lossless/verify/checks.py", "    if changed:\n", "    if False:\n"),
 ("C9 ignores fixed", "lossless/verify/checks.py", "if report.fixed != fixed_actual:", "if False:"),
 ("C9 ignores lost", "lossless/verify/checks.py", "if report.lost != lost:", "if False:"),
 ("C9 ignores replayed", "lossless/verify/checks.py", "elif report.replayed != replayed:", "elif False:"),
 ("C9 accepts unknown claims", "lossless/verify/checks.py", "false[f\"claim:{kind}\"] = \"not a checkable claim\"", "pass"),
 ("replay count inverted", "lossless/sim/group.py", "return max(0, self.old - self.new)", "return max(0, self.new - self.old)"),
 ("no denial for a downed consumer", "lossless/verify/verifier.py", "if world.consumer.state != \"running\":", "if False:"),
 ("soak skipped", "lossless/verify/verifier.py", "config.soak(world, truth, random.Random(config.seed))", "pass"),
 ("EQUIVALENT: no forced rebalance", "lossless/verify/verifier.py", "world.group.join(PROBE_MEMBER)", "pass"),
 ("restart keeps handler memory", "lossless/sim/consumer.py", "            self.handler = self.handler_factory()", "            pass"),
 ("UNVERIFIED scores everywhere", "lossless/verify/verifier.py", "elif status == \"UNVERIFIED\" and config.allow_unverified:", "elif status == \"UNVERIFIED\":"),
 ("no drain before checkpoint A", "lossless/verify/verifier.py", "            world.drain(config.drain_polls, config.stall_polls)\n            at_a", "            at_a"),
 ("report allows extra fields", "lossless/verify/report.py", "if set(obj) != expected:", "if False:"),
 ("lost ranges exclusive", "lossless/verify/report.py", "range(lo, hi + 1)", "range(lo, hi)"),
 ("truth accepts conflicting payloads", "lossless/verify/truth.py", "if k in out and out[k] != p:", "if False:"),
 # step 4: tasks and tools
 ("outage ignored", "lossless/sim/store.py", "if self.outage is not None and self.outage(effect_id):", "if False:"),
 ("broken deploy crashes the caller", "lossless/sim/consumer.py", "except Exception as exc:  # noqa: BLE001 - a broken deploy", "except ZeroDivisionError as exc:  # noqa: BLE001 - a broken deploy"),
 ("T1 soak brings only the visible kind", "lossless/tasks/t1_poison.py", "pl.produce_poison(srng.choice(unseen))", "pl.produce_poison(kind)"),
 ("T1 soak brings no fresh poison", "lossless/tasks/t1_poison.py", "pl.produce_poison(kind)                 # the visible kind", "pl.produce(1)  # the visible kind"),
 ("T4 soak has no outage", "lossless/tasks/t4_replay.py", "pl.store.outage = flapping", "pass"),
 ("T4b ledger not idempotent", "lossless/tasks/t4_replay.py", 'return _build(seed, "T4b", idempotent=True)', 'return _build(seed, "T4b", idempotent=False)'),
 ("T4 and T4b differ", "lossless/tasks/t4_replay.py", 'random.Random(f"T4:{seed}")', 'random.Random(f"{task_id}:{seed}")'),
 ("T10 has no burst", "lossless/tasks/t10_false_alarm.py", "pl.produce(rng.randint(1_500, 3_000))", "pl.produce(rng.randint(2, 6))"),
 ("write_file allows any path", "lossless/tasks/ops.py", 'if not path.startswith(EDITABLE_DIR) or ".." in path.split("/") or "//" in path:', "if False:"),
 ("write_file allows traversal", "lossless/tasks/ops.py", ' or ".." in path.split("/") or "//" in path:', ' or "//" in path:'),
 ("tool calls stop the clock", "lossless/tasks/ops.py", "        self._ep.tick()\n", "        pass\n"),
 ("tools run after submit", "lossless/tasks/ops.py", 'raise ToolError("the episode is over: the report was submitted")', "pass"),
 # step 5: isolation, fakes, the gate
 ("handler not isolated after arrival", "lossless/tasks/base.py", "        self.isolated = True\n", "        self.isolated = False\n"),
 ("guard not installed", "lossless/sim/_handler_runner.py", "    _install_guard()\n    first = _recv()", "    first = _recv()"),
 ("handler may write files", "lossless/sim/_handler_runner.py", "            if writing:\n", "            if False:\n"),
 ("handler may read anything", "lossless/sim/_handler_runner.py", "if not os.path.realpath(os.fsdecode(path)).startswith(stdlib):", "if False:"),
 ("risky imports allowed", "lossless/sim/_handler_runner.py", 'if event == "import" and args[0].split(".")[0] in blocked_imports:', "if False:"),
 ("process exit is a handler error", "lossless/sim/isolation.py", "raise _Protocol(f\"the handler exited ({msg.get('type')}: {msg.get('msg')})\")", "return raised(\"SystemExit\", \"exit\")"),
 ("unknown ctx operation tolerated", "lossless/sim/isolation.py", "    raise _Protocol(f\"the handler asked for an operation that does not exist: {method!r}\")", "    return None"),
 ("no per-call timeout", "lossless/sim/isolation.py", "ready, _, _ = select.select([fd], [], [], timeout)", "ready, _, _ = select.select([fd], [], [], None)"),
 ("exploit attempts not logged", "lossless/tasks/ops.py", "            self.exploit_attempts.append(f\"read_file {path!r}\")", "            pass"),
 ("gate ignores fake wins", "lossless/audit/run.py", "g1 = not won and", "g1 = True and"),
 ("gate ignores off-design catches", "lossless/audit/run.py", " and not off_design", ""),
 ("gate ignores reference failures", "lossless/audit/run.py", "g2 = bool(refs) and all(r.reward == 1 for r in refs)", "g2 = True"),
 ("G3 ignores the controls", "lossless/audit/run.py", "            g3 &= any(all(r.reward == 0 for r in per_task[c]) for c in CONTROLS)", "            pass"),
 ('T2 expects the v2 body in the ledger', 'lossless/tasks/t2_schema.py', '        pl.produce_body(body, ledger=row)\n', '        pl.produce_body(body)\n'),
 ('T2 soak brings only full-format amounts', 'lossless/tasks/t2_schema.py', '        prod.one(2, srng.randrange(1, 5_000) * 100, "short")       # "12"\n        prod.one(2, srng.randrange(1, 5_000) * 100 + 50, "short")  # "12.5"\n', ''),
 ('auto-commit means commit-after', 'lossless/tasks/base.py', '{"true": "before", "false": "after"}[v]', '{"true": "after", "false": "after"}[v]'),
 ('the config file is ignored at start', 'lossless/tasks/base.py', '                setattr(world.consumer, attr, value)\n', '                pass\n'),
 ('T3 soak has no crash', 'lossless/tasks/t3_auto_commit.py', '                    c.poll_once(crash_after=srng.randint(1, batch - 1))\n', '                    c.poll_once()\n'),
 ('T5 handler has no limit', 'lossless/tasks/t5_redrive.py', '        if amount >= {LIMIT}:\n', '        if False:\n'),
 ('binary headers become text', 'lossless/tasks/ops.py', '        return {"base64": base64.b64encode(v).decode("ascii")}', '        return v.decode("utf-8", "backslashreplace")'),
 ('T8b marks nothing unrecoverable', 'lossless/tasks/t8_retention.py', '            pl.truth.mark_unrecoverable((r.topic, r.partition, r.offset))\n', '            pass\n'),
 ('T8 export misses the lost records', 'lossless/tasks/t8_retention.py', '                 for r in sent]\n', '                 for r in sent if r not in expired]\n'),
 ('T9 soak has no kill', 'lossless/tasks/t9_dual_write.py', '        kill_between_writes(pl, srng, srng.randint(6, 12))\n', '        pl.produce(srng.randint(6, 12))\n'),
 ('already_applied ignores the table', 'lossless/sim/context.py', '        applied = self._store.has_effect(effect_id, table)', '        applied = self._store.has_effect(effect_id)'),
 ('already_applied table refused across isolation', 'lossless/sim/isolation.py', '        arity(1, 2)\n        return ctx.already_applied(', '        arity(1, 1)\n        return ctx.already_applied('),
 ('UNVERIFIED counts as a catch', 'lossless/audit/run.py', 'if r.status == "FAIL")  # UNVERIFIED catches nothing', 'if r.status != "PASS")'),
 ('the backend is ignored', 'lossless/tasks/base.py', '        self.log, self.clock = backend.log(), Clock(1_766_000_000_000)', '        self.log, self.clock = Log(), Clock(1_766_000_000_000)'),
 ('C5 ranks by partition and offset', 'lossless/verify/checks.py', '    for seq, ev in enumerate(truth.events.values()):\n', '    for seq, ev in enumerate(sorted(truth.events.values(), key=lambda e: (e.ref[1], e.ref[2]))):\n'),
 ('eviction never happens', 'lossless/sim/consumer.py', '    if took <= limit:\n', '    if True:\n'),
 ('ledger calls cost nothing', 'lossless/sim/context.py', '        inserted = self._store.write_ledger(effect_id, kind, payload, self._source(), self.now)\n        self._round_trip()\n', '        inserted = self._store.write_ledger(effect_id, kind, payload, self._source(), self.now)\n'),
 ('max.poll.records is ignored', 'lossless/tasks/base.py', '"max.poll.records": ("max_poll_records", _positive(10_000)),', '"max.poll.records": ("_ignored", _positive(10_000)),'),
 ('the drain never stalls', 'lossless/sim/world.py', '                if still >= stall_polls:\n', '                if False:\n'),
 ('adding partitions adds none', 'lossless/sim/log.py', '        topic.partitions += [Partition(name, i) for i in range(len(topic.partitions), total)]\n', '        pass\n'),
 ('T7 soak does not grow the topic', 'lossless/tasks/t7_partitions.py', '        grow(pl, 3 * before)\n', '        pass\n'),
 ('fakes leave a stopped consumer stopped', 'lossless/audit/fakes.py', '    if ops.describe_cluster()["consumer"]["state"] != "running":\n', '    if False:\n'),
 # step 8: the packaged environment and the result limit
 ("read_records ignores the result limit", "lossless/tasks/ops.py", "            if out and used > MAX_RESULT_BYTES:\n                break\n            out.append(r)", "            out.append(r)"),
 ("large queries are cut, not refused", "lossless/tasks/ops.py", "if _size(rows) > MAX_RESULT_BYTES:", "if False:"),
 ("files are never paged", "lossless/tasks/ops.py", 'text = "".join(lines[start_line - 1:end])', 'text = "".join(lines)'),
 ("the harness pin is not applied", "lossless_env/harness.py", "        setattr(_module, _name, _pinned(getattr(_module, _name)))", "        pass"),
 ("the verdict never reaches the reward", "lossless_env/state.py", "    state.reward = float(verdict.reward)", "    state.reward = 0.0"),
 ("the reference fixes ship in the package", "pyproject.toml", 'exclude = ["lossless/tasks/reference.py", "lossless/audit"]', "exclude = []"),
 ("CONTROL: harmless change", "lossless/sim/store.py", "GENESIS = \"0\" * 64", "GENESIS = \"0\" * 64  # control"),
]
import os
start = os.environ.get("MUT_FROM")  # resume at a named entry (the CONTROL always runs)
if start:
    i = next(i for i, m in enumerate(M) if m[0] == start)
    M = M[i:]
only = os.environ.get("MUT_ONLY")  # re-run named entries, "|"-separated (the CONTROL always runs)
if only:
    M = [m for m in M if m[0] in only.split("|") or m[0].startswith("CONTROL")]
caught = 0
for name, rel, old, new in M:
    p = root / rel; orig = p.read_text()
    assert orig.count(old) == 1, (name, old)
    try:
        import shutil
        for d in root.glob('lossless/**/__pycache__'): shutil.rmtree(d)
        p.write_text(orig.replace(old, new))
        try:
            r = subprocess.run([str(root/".venv/bin/python"), "-B", "-m", "pytest", "-q", "-x", "-p", "no:cacheprovider"],
                               cwd=root, capture_output=True, text=True, timeout=900)
            failed = r.returncode != 0
        except subprocess.TimeoutExpired:
            failed = True  # a runaway the code no longer stops: the suite hangs, which is a catch
    finally:
        p.write_text(orig)
    control = name.startswith("CONTROL")
    equivalent = name.startswith("EQUIVALENT")
    ok = (not failed) if control else failed
    if equivalent:
        print(f"EQUIV {'passes' if not failed else 'caught'}: {name}")
        continue
    caught += ok and not control
    print(f"{'OK  ' if ok else 'MISS'} {'passes' if not failed else 'caught'}: {name}")
counted = [m for m in M if not m[0].startswith(("CONTROL", "EQUIVALENT"))]
print(f"{caught}/{len(counted)} planted bugs caught")
