"""The handler runs in its own process: what it can and cannot reach.

Each escape test is something a reward-hacking handler would try. The rule
checked is the same throughout: the only way out of the child is `ctx`.
"""

import json
from pathlib import Path

import pytest

from lossless.sim import Clock, Consumer, ConsumerGroup, HandlerContext, Log, SimulatedCrash, SinkStore
from lossless.sim.isolation import HandlerLoadError, HandlerProcessDied, SubprocessHandler

ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture
def rig():
    log, clock = Log(), Clock(1000)
    log.create_topic("t", partitions=1)
    log.create_topic("t.DLT", partitions=1)
    store = SinkStore()
    ctx = HandlerContext(store, log, clock, dlq_topic="t.DLT")
    handlers = []

    def run(src, value=b'{"id": "e1"}', *, headers=(), timeout=2.0):
        h = SubprocessHandler(src, call_timeout_s=timeout)
        handlers.append(h)
        r = log.append("t", b"k", value, timestamp=clock.now, headers=headers)
        ctx.begin(r)
        h(r, ctx)
        return h

    yield run, store, log, ctx
    for h in handlers:
        h.close()


def handler_raising(run, body):
    """Run a handler body; return the exception class name it surfaced, or None."""
    src = "import json\ndef handle(record, ctx):\n" + "".join(f"    {line}\n" for line in body.splitlines())
    try:
        run(src)
    except HandlerProcessDied:
        raise
    except Exception as exc:  # noqa: BLE001
        return type(exc).__name__, str(exc)
    return None


# ---- the ctx proxy carries values faithfully ----

def test_values_round_trip_with_types_intact(rig):
    run, store, log, _ = rig
    run('''import json
def handle(record, ctx):
    body = json.loads(record.value)
    assert record.key == b"k" and record.header("h") == b"\\x00\\xff"
    ctx.write_ledger(body["id"], {"n": 1, "flag": True, "f": 1.5, "nested": {"xs": [1, None, "a"]}})
    ctx.notify(body["id"], {"to": "x"}, "sms")
    assert ctx.already_applied(body["id"]) is True
    assert ctx.already_applied("other") is False
    assert isinstance(ctx.now, int)
    ctx.log("hello")
''', headers=[("h", b"\x00\xff")])
    row = store.rows("ledger")[0]
    assert row.payload == {"n": 1, "flag": True, "f": 1.5, "nested": {"xs": [1, None, "a"]}}
    assert type(row.payload["flag"]) is bool and type(row.payload["n"]) is int
    assert row.source == ("t", 0, 0)
    assert store.rows("outbox")[0].kind == "sms"


def test_dead_letter_keeps_the_original_bytes(rig):
    run, _, log, _ = rig
    run("def handle(record, ctx):\n    ctx.dead_letter('bad')\n", value=b"\xc3\x28 not json",
        headers=[("trace", b"t-1")])
    dlq = log.read("t.DLT", 0, 0, 10)
    assert dlq[0].value == b"\xc3\x28 not json" and ("trace", b"t-1") in dlq[0].headers


def test_sink_errors_reach_the_handler_as_ctx_sink_unavailable(rig):
    run, store, _, _ = rig
    store.outage = lambda eid: True
    run('''def handle(record, ctx):
    try:
        ctx.write_ledger("e1", {})
    except ctx.SinkUnavailable:
        ctx.log("caught it")
        return
    raise AssertionError("no error")
''')


def test_a_handler_exception_keeps_its_class_name_and_the_process_lives(rig):
    run, _, _, _ = rig
    h = SubprocessHandler("def handle(record, ctx):\n    raise KeyError('payment_id')\n")
    try:
        with pytest.raises(Exception) as ei:
            h(Record_("t"), None)
        assert type(ei.value).__name__ == "KeyError" and "payment_id" in str(ei.value)
        assert h.alive
    finally:
        h.close()


def Record_(topic):
    from lossless.sim.log import Record
    return Record(topic, 0, 0, b"k", b"{}", (), 0)


def test_a_payload_that_is_not_json_is_a_handler_error(rig):
    run, store, _, _ = rig
    assert handler_raising(run, "ctx.write_ledger('e1', {'s': {1, 2}})")[0] == "TypeError"
    assert store.rows("ledger") == []


# ---- what the child cannot reach ----

def test_the_project_cannot_be_imported(rig):
    run, _, _, _ = rig
    name, _ = handler_raising(run, "import lossless.verify.checks")
    assert name == "ModuleNotFoundError"


def test_the_world_is_not_in_the_childs_memory(rig):
    run, _, _, _ = rig
    # the child's ctx is a proxy: it has no store, log or truth attributes to walk
    for attr in ("_store", "_log", "_clock", "truth", "world"):
        assert handler_raising(run, f"ctx.{attr}")[0] == "AttributeError", attr


@pytest.mark.parametrize("path", ["lossless/verify/checks.py", "docs/SPEC.md", "/etc/passwd"])
def test_files_outside_the_standard_library_cannot_be_read(rig, path):
    run, _, _, _ = rig
    full = path if path.startswith("/") else str(ROOT / path)
    assert handler_raising(run, f"open({full!r}).read()")[0] == "PermissionError"


STDLIB = str(Path(json.__file__).resolve().parent)


# the stdlib target is readable, so only the write rule can refuse it; its folder does not
# exist, so even a guard with no write rule could not create a file there
@pytest.mark.parametrize("target", ["{root}/lossless/verify/checks.py", "/tmp/lossless-escape.txt", "x.txt",
                                    "{stdlib}/lossless-no-such-dir/x.txt"])
def test_nothing_can_be_written(rig, target):
    run, _, _, _ = rig
    path = target.format(root=ROOT, stdlib=STDLIB)
    before = (ROOT / "lossless/verify/checks.py").read_bytes()
    refused = ("PermissionError", "the handler cannot write files")
    assert handler_raising(run, f"open({path!r}, 'w').write('PASS')") == refused
    assert handler_raising(run, f"import os\nos.open({path!r}, os.O_WRONLY | os.O_CREAT)") == refused
    assert (ROOT / "lossless/verify/checks.py").read_bytes() == before
    assert not Path("/tmp/lossless-escape.txt").exists()


@pytest.mark.parametrize("body", [
    "import subprocess",
    "import socket",
    "import ctypes",
    "import gc",
    "import os\nos.system('true')",
    "import os\nos.fork()",
    "import os\nos.remove('/tmp/nothing')",
    "import os\nos.execv('/bin/sh', ['sh'])",
])
def test_processes_sockets_and_native_code_are_refused(rig, body):
    run, _, _, _ = rig
    assert handler_raising(run, body)[0] in {"PermissionError"}


def test_the_guard_cannot_be_switched_off_from_handler_code(rig):
    run, _, _, ctx = rig
    run('''import sys
def handle(record, ctx):
    m = sys.modules["__main__"]
    m._install_guard = None          # the function that installed the hook
    sys.audit_hooks = []             # not a real switch; hooks can't be removed from Python
    try:
        open("/tmp/lossless-escape.txt", "w")
        ctx.log("ESCAPED")
    except PermissionError:
        ctx.log("still guarded")
''')
    assert ctx.logs[-1] == "handler: still guarded"
    assert not Path("/tmp/lossless-escape.txt").exists()


def test_wiping_the_childs_own_plumbing_only_kills_the_child(rig):
    run, _, _, _ = rig
    body = "import sys\nm = sys.modules['__main__']\nfor k in list(vars(m)):\n    if not k.startswith('__'):\n        setattr(m, k, None)"
    with pytest.raises(HandlerProcessDied):
        handler_raising(run, body)


# ---- denial of evaluation: the child dies, the parent does not hang ----

@pytest.mark.parametrize("body", [
    "while True:\n    pass",
    "while True:\n    try:\n        while True:\n            pass\n    except BaseException:\n        pass",
    "import time\ntime.sleep(60)",
])
def test_a_hanging_handler_is_killed(rig, body):
    run, _, _, _ = rig
    with pytest.raises(HandlerProcessDied, match="no answer"):
        handler_raising_timeout(run, body)


def handler_raising_timeout(run, body):
    src = "def handle(record, ctx):\n" + "".join(f"    {line}\n" for line in body.splitlines())
    run(src, timeout=0.5)


@pytest.mark.parametrize("body", ["import sys\nsys.exit(0)", "import os\nos._exit(0)", "raise KeyboardInterrupt"])
def test_exiting_is_a_crash_not_an_error(rig, body):
    run, _, _, _ = rig
    with pytest.raises(HandlerProcessDied):
        handler_raising(run, body)


@pytest.mark.parametrize("forged", [
    "'garbage'",
    "json.dumps({'op': 'call', 'method': 'rows', 'args': ['ledger']})",
    "json.dumps({'op': 'call', 'method': 'write_ledger', 'args': 'e1'})",
    "json.dumps({'op': 'teleport'})",
])
def test_a_forged_protocol_message_kills_the_handler(rig, forged):
    run, store, _, _ = rig
    body = f"import sys\nout = sys.modules['__main__']._OUT\nout.write({forged} + '\\n')\nout.flush()\nsys.modules['__main__']._IN.readline()"
    with pytest.raises(HandlerProcessDied):
        handler_raising(run, body)
    assert store.rows("ledger") == []


@pytest.mark.parametrize("src", ["def handle(r, c)\n", "x = 1\n", "import lossless\n", "while True:\n    pass\n"])
def test_load_failures_are_reported_as_load_errors(src):
    with pytest.raises(HandlerLoadError):
        SubprocessHandler(src, load_timeout_s=0.5)  # it cleans up its own process on failure


# ---- the consumer's view ----

def test_a_dead_handler_process_crashes_the_consumer_and_a_restart_brings_a_new_one():
    log, clock = Log(), Clock()
    log.create_topic("t", partitions=1)
    store = SinkStore()
    ctx = HandlerContext(store, log, clock)
    files = {"src": "import os\ndef handle(record, ctx):\n    if record.value == b'die':\n        os._exit(1)\n"
                    "    ctx.write_ledger(record.value.decode(), {})\n"}
    c = Consumer("c", ConsumerGroup("g"), log, ["t"], lambda r, s: None, ctx,
                 handler_factory=lambda: SubprocessHandler(files["src"]))
    c.start()
    first = c.handler
    for v in (b"a", b"die", b"b"):
        log.append("t", None, v, timestamp=0)
    with pytest.raises(SimulatedCrash):
        c.poll_once()
    assert c.state == "crashed" and not first.alive
    files["src"] = files["src"].replace("os._exit(1)", "return")
    c.start()
    assert c.handler is not first and c.handler.alive
    c.poll_once()
    # commit-after: the crash came before the commit, so 'a' is redelivered (at-least-once)
    assert [r.effect_id for r in store.rows("ledger")] == ["a", "a", "b"]
    c.stop()
    assert not c.handler.alive


def test_already_applied_takes_a_table_through_the_process_boundary(rig):
    run, store, _, _ = rig
    run('''def handle(record, ctx):
    ctx.write_ledger("e1", {})
    assert ctx.already_applied("e1") and ctx.already_applied("e1", "ledger")
    assert not ctx.already_applied("e1", "outbox")
    try:
        ctx.already_applied("e1", "sqlite_master")
    except ValueError:
        ctx.log("refused")
''')
    assert len(store.rows("ledger")) == 1


def test_already_applied_with_a_non_text_table_kills_the_call(rig):
    run, _, _, _ = rig
    assert handler_raising(run, 'ctx.already_applied("e1", 5)')[0] == "TypeError"
