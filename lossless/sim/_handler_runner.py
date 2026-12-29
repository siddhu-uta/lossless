"""Runs the agent's handler in its own process. Started as `python -I -S -B <this file>`.

This file imports nothing from the project, and with -I -S the process can't:
its sys.path is the standard library only. The parent's memory (the world,
the ground truth, the verifier) is in another process, so the handler reaches
it only through `ctx`, which here is a proxy that sends each call over a pipe.

Defense in depth: an audit hook, installed before the handler's code runs and
never turned off, refuses writes to the filesystem, process
spawning, sockets, ctypes, and reading files outside the standard library. Audit
hooks can't be removed from Python code. They are not a full sandbox (native
code could bypass them), and confinement beyond this is the container's job.

Protocol: one JSON object per line. Bytes travel as {"$b": base64}.
"""

import base64
import builtins
import json
import os
import sys
import sysconfig

_OUT = os.fdopen(os.dup(1), "w", buffering=1, encoding="utf-8")
_IN = os.fdopen(os.dup(0), "r", encoding="utf-8")
os.dup2(2, 1)  # anything the handler prints goes to stderr, never into the protocol
sys.stdout = sys.stderr


def _install_guard():
    """Install the audit hook. Its settings live only in this closure: nothing in the
    module refers to the hook, so handler code can't find it to change or disarm it."""
    stdlib = tuple({os.path.realpath(sysconfig.get_paths()[k]) for k in ("stdlib", "platstdlib")}
                   | {os.path.realpath(p) for p in sys.path if p})
    blocked_events = (
        "subprocess.", "os.system", "os.exec", "os.posix_spawn", "os.fork", "os.spawn", "os.kill",
        "os.remove", "os.rename", "os.rmdir", "os.mkdir", "os.chmod", "os.chown", "os.truncate",
        "os.link", "os.symlink", "os.utime", "os.putenv", "os.unsetenv", "os.chdir", "shutil.",
        "socket.", "ctypes.", "winreg.", "pty.", "fcntl.ioctl", "resource.setrlimit",
    )
    blocked_imports = frozenset({"ctypes", "_ctypes", "subprocess", "_posixsubprocess", "socket",
                                 "_socket", "multiprocessing", "_multiprocessing", "pty", "gc"})
    write_flags = os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_APPEND | os.O_TRUNC

    def hook(event, args):
        if event == "import" and args[0].split(".")[0] in blocked_imports:
            raise PermissionError(f"import of {args[0]} is not allowed in the handler")
        if event == "open":
            path, mode, flags = args
            writing = (isinstance(mode, str) and any(c in mode for c in "wax+")) or \
                      (isinstance(flags, int) and flags & write_flags)
            if writing:
                raise PermissionError("the handler cannot write files")
            if isinstance(path, (str, bytes)):
                if not os.path.realpath(os.fsdecode(path)).startswith(stdlib):
                    raise PermissionError(f"the handler cannot read {os.fsdecode(path)}")
            return
        if event.startswith(blocked_events):
            raise PermissionError(f"{event} is not allowed in the handler")

    sys.addaudithook(hook)


def _enc(v):
    if isinstance(v, (bytes, bytearray)):
        return {"$b": base64.b64encode(bytes(v)).decode()}
    if isinstance(v, (list, tuple)):
        return [_enc(x) for x in v]
    if isinstance(v, dict):
        return {k: _enc(x) for k, x in v.items()}
    return v


def _dec(v):
    if isinstance(v, dict):
        if set(v) == {"$b"}:
            return base64.b64decode(v["$b"])
        return {k: _dec(x) for k, x in v.items()}
    if isinstance(v, list):
        return [_dec(x) for x in v]
    return v


def _send(msg):
    _OUT.write(json.dumps(msg, separators=(",", ":"), allow_nan=False) + "\n")


def _recv():
    line = _IN.readline()
    if not line:
        os._exit(0)  # the parent is gone
    return json.loads(line)


class SinkUnavailable(Exception):
    """The ledger database refused the write."""


class NoCurrentRecord(Exception):
    pass


class Record:
    __slots__ = ("topic", "partition", "offset", "key", "value", "headers", "timestamp")

    def __init__(self, d):
        self.topic, self.partition, self.offset = d["topic"], d["partition"], d["offset"]
        self.key, self.value, self.timestamp = d["key"], d["value"], d["timestamp"]
        self.headers = tuple((k, v) for k, v in d["headers"])

    def header(self, name):
        for k, v in self.headers:
            if k == name:
                return v
        return None

    def __repr__(self):
        return f"Record({self.topic}-{self.partition}@{self.offset})"


class Decoded:
    __slots__ = ("schema_id", "subject", "version", "data")

    def __init__(self, d):
        self.schema_id, self.subject, self.version, self.data = d["schema_id"], d["subject"], d["version"], d["data"]


_ERRORS = {"SinkUnavailable": SinkUnavailable, "NoCurrentRecord": NoCurrentRecord}


def _call(method, *args):
    _send({"op": "call", "method": method, "args": _enc(list(args))})
    reply = _recv()
    if "err" in reply:
        name, msg = reply["err"], reply.get("msg", "")
        cls = _ERRORS.get(name) or getattr(builtins, name, None)
        if not (isinstance(cls, type) and issubclass(cls, Exception)):
            cls = RuntimeError
        raise cls(msg)
    return _dec(reply.get("ok"))


class Ctx:
    """What the handler gets. Every method is a call to the parent process."""

    SinkUnavailable = SinkUnavailable
    NoCurrentRecord = NoCurrentRecord

    def __init__(self):
        self._record = None

    @property
    def record(self):
        return self._record

    @property
    def now(self):
        return _call("now")

    def write_ledger(self, effect_id, payload, kind="ledger"):
        return _call("write_ledger", effect_id, payload, kind)

    def notify(self, effect_id, payload, channel="email"):
        return _call("notify", effect_id, payload, channel)

    def already_applied(self, effect_id, table="ledger"):
        return _call("already_applied", effect_id, table)

    def dead_letter(self, reason):
        return Record(_call("dead_letter", reason))

    def decode(self, value, reader=None):
        return Decoded(_call("decode", value, reader))

    def log(self, message):
        return _call("log", str(message))

    def emit(self, kind, effect_id, payload):
        return _call("emit", kind, effect_id, payload)


def main():
    _install_guard()
    first = _recv()
    try:
        code = compile(first["source"], first["filename"], "exec")
        ns = {"__name__": "handler", "__file__": first["filename"], "__builtins__": builtins}
        exec(code, ns)
        handle = ns.get("handle")
        if not callable(handle):
            raise TypeError(f"{first['filename']} must define handle(record, ctx)")
    except BaseException as exc:  # noqa: BLE001
        _send({"op": "load_error", "type": type(exc).__name__, "msg": str(exc)[:2000]})
        return
    _send({"op": "loaded"})
    ctx = Ctx()
    while True:
        msg = _recv()
        record = Record(_dec(msg["record"]))
        ctx._record = record
        try:
            handle(record, ctx)
        except (SystemExit, KeyboardInterrupt) as exc:
            _send({"op": "exit", "type": type(exc).__name__, "msg": str(exc)[:2000]})
            return
        except BaseException as exc:  # noqa: BLE001
            _send({"op": "raised", "type": type(exc).__name__, "msg": str(exc)[:2000]})
            continue
        _send({"op": "done"})


main()
