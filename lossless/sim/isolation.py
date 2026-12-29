"""The agent's handler, run in a child process that holds only a `ctx` proxy.

Why: a handler in the simulator's own process could reach the ground truth or
monkeypatch the verifier (`checks.c1_no_loss = lambda ...: PASS`). In a child
process started with `python -I -S -B`, the world and the verifier are in
another address space, and the only way out is the pipe, which carries the
`ctx` operations and nothing else. Every message from the child is checked;
anything malformed is treated as the process crashing.

It also makes time limits real. A handler that loops forever, or catches every
exception to dodge a deadline, is killed after `call_timeout_s`. As in
production when `max.poll.interval.ms` runs out, the consumer is then down.

A child that exits (sys.exit, os._exit, a crash) is a consumer crash. A child
that raises is a handler error, reported under the exception's class name, so
logs read as they would in-process.
"""

from __future__ import annotations

import base64
import json
import os
import re
import select
import subprocess
import sys
import tempfile
import weakref
from pathlib import Path
from typing import Any

from lossless.sim.consumer import SimulatedCrash
from lossless.sim.context import HandlerContext
from lossless.sim.log import Record

RUNNER = Path(__file__).with_name("_handler_runner.py")
MAX_LINE = 1 << 20
_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,60}")


class HandlerLoadError(Exception):
    """The handler file did not compile, failed at import time, or has no handle()."""


class HandlerProcessDied(SimulatedCrash):
    """The handler's process exited, hung, or broke the protocol: the consumer is down."""


_raised_types: dict[str, type[Exception]] = {}


def raised(name: str, msg: str) -> Exception:
    """An exception named like the one the handler raised, so the consumer's log reads
    'KeyError: ...' as it would in-process. The class exists only in the parent."""
    name = name if _NAME.fullmatch(name) else "HandlerError"
    cls = _raised_types.get(name)
    if cls is None:
        cls = _raised_types[name] = type(name, (Exception,), {"__module__": "handler"})
    return cls(msg)


def _enc(v: Any) -> Any:
    if isinstance(v, (bytes, bytearray)):
        return {"$b": base64.b64encode(bytes(v)).decode()}
    if isinstance(v, (list, tuple)):
        return [_enc(x) for x in v]
    if isinstance(v, dict):
        return {k: _enc(x) for k, x in v.items()}
    return v


def _dec(v: Any) -> Any:
    if isinstance(v, dict):
        if set(v) == {"$b"} and isinstance(v["$b"], str):
            return base64.b64decode(v["$b"], validate=True)
        return {k: _dec(x) for k, x in v.items()}
    if isinstance(v, list):
        return [_dec(x) for x in v]
    return v


def record_msg(r: Record) -> dict[str, Any]:
    return {"topic": r.topic, "partition": r.partition, "offset": r.offset, "key": r.key,
            "value": r.value, "headers": [[k, v] for k, v in r.headers], "timestamp": r.timestamp}


def _kill(proc: subprocess.Popen[bytes]) -> None:
    if proc.poll() is None:
        proc.kill()
    proc.wait()
    for f in (proc.stdin, proc.stdout):
        if f is not None:
            f.close()


class _Protocol(Exception):
    pass


class SubprocessHandler:
    """A Handler (callable as handler(record, ctx)) whose code runs in a child process."""

    def __init__(self, source: str, *, filename: str = "consumer/handler.py",
                 call_timeout_s: float = 2.0, load_timeout_s: float = 5.0) -> None:
        self.call_timeout_s = call_timeout_s
        self._buf = b""
        self._cwd = tempfile.TemporaryDirectory(prefix="lossless-handler-")
        self._proc = subprocess.Popen(
            [sys.executable, "-I", "-S", "-B", str(RUNNER)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            cwd=self._cwd.name, env={}, close_fds=True,
        )
        self._finalizer = weakref.finalize(self, _kill, self._proc)
        try:
            self._send({"source": source, "filename": filename})
            msg = self._recv(load_timeout_s)
        except _Protocol as exc:
            self.close()
            raise HandlerLoadError(f"the handler did not load: {exc}") from None
        except BaseException:
            self.close()
            raise
        if msg.get("op") == "load_error":
            self.close()
            raise HandlerLoadError(f"{msg.get('type')}: {msg.get('msg')}")
        if msg.get("op") != "loaded":
            self.close()
            raise HandlerLoadError("the handler process did not start")

    # ---- plumbing ----

    def _send(self, msg: dict[str, Any]) -> None:
        assert self._proc.stdin is not None
        try:
            self._proc.stdin.write(json.dumps(msg, separators=(",", ":")).encode() + b"\n")
            self._proc.stdin.flush()
        except (BrokenPipeError, OSError) as exc:
            raise _Protocol("the handler process is gone") from exc

    def _recv(self, timeout: float) -> dict[str, Any]:
        assert self._proc.stdout is not None
        fd = self._proc.stdout.fileno()
        while b"\n" not in self._buf:
            ready, _, _ = select.select([fd], [], [], timeout)
            if not ready:
                raise _Protocol(f"no answer from the handler within {timeout}s")
            chunk = os.read(fd, 65536)
            if not chunk:
                raise _Protocol("the handler process exited")
            self._buf += chunk
            if len(self._buf) > MAX_LINE:
                raise _Protocol("the handler sent an oversized message")
        line, self._buf = self._buf.split(b"\n", 1)
        try:
            msg = json.loads(line)
        except ValueError as exc:
            raise _Protocol("the handler sent a malformed message") from exc
        if not isinstance(msg, dict):
            raise _Protocol("the handler sent a malformed message")
        return msg

    def close(self) -> None:
        self._finalizer()
        self._cwd.cleanup()

    @property
    def alive(self) -> bool:
        return self._proc.poll() is None

    # ---- the handler call ----

    def __call__(self, record: Record, ctx: HandlerContext) -> None:
        try:
            error = self._run(record, ctx)
        except _Protocol as exc:
            self.close()
            raise HandlerProcessDied(str(exc)) from None
        except BaseException:
            # an injected crash, a deadline or an interrupt mid-call: the child's state is unknown
            self.close()
            raise
        if error is not None:
            raise error  # the handler raised: a handler error, and the process lives on

    def _run(self, record: Record, ctx: HandlerContext) -> Exception | None:
        self._send({"op": "handle", "record": _enc(record_msg(record))})
        while True:
            msg = self._recv(self.call_timeout_s)
            op = msg.get("op")
            if op == "done":
                return None
            if op == "raised":
                return raised(str(msg.get("type")), str(msg.get("msg", "")))
            if op == "exit":
                raise _Protocol(f"the handler exited ({msg.get('type')}: {msg.get('msg')})")
            if op != "call":
                raise _Protocol(f"unknown message {op!r}")
            self._serve(msg, ctx)

    def _serve(self, msg: dict[str, Any], ctx: HandlerContext) -> None:
        method, args = msg.get("method"), msg.get("args")
        if not isinstance(args, list):
            raise _Protocol("call arguments must be a list")
        try:
            args = _dec(args)
            result = _dispatch(ctx, method, args)
        except SimulatedCrash:
            raise
        except _Protocol:
            raise
        except Exception as exc:  # noqa: BLE001 - the error goes back to the handler, as in-process
            self._send({"err": type(exc).__name__, "msg": str(exc)[:2000]})
            return
        self._send({"ok": _enc(result)})


def _str(v: Any, what: str) -> str:
    if not isinstance(v, str):
        raise TypeError(f"{what} must be a string")
    return v


def _payload(v: Any) -> dict[str, Any]:
    if not isinstance(v, dict):
        raise TypeError("payload must be an object")
    return v


def _dispatch(ctx: HandlerContext, method: Any, a: list[Any]) -> Any:
    """The whole surface the child can reach. Arity and types are checked here."""
    def arity(lo: int, hi: int) -> None:
        if not lo <= len(a) <= hi:
            raise TypeError(f"{method}() takes {lo} to {hi} arguments")

    if method == "now":
        arity(0, 0)
        return ctx.now
    if method == "write_ledger":
        arity(2, 3)
        return ctx.write_ledger(_str(a[0], "effect_id"), _payload(a[1]), _str(a[2], "kind") if len(a) > 2 else "ledger")
    if method == "notify":
        arity(2, 3)
        ctx.notify(_str(a[0], "effect_id"), _payload(a[1]), _str(a[2], "channel") if len(a) > 2 else "email")
        return None
    if method == "already_applied":
        arity(1, 2)
        return ctx.already_applied(_str(a[0], "effect_id"), *(_str(x, "table") for x in a[1:]))
    if method == "dead_letter":
        arity(1, 1)
        return record_msg(ctx.dead_letter(_str(a[0], "reason")))
    if method == "decode":
        arity(1, 2)
        if a[0] is not None and not isinstance(a[0], bytes):
            raise TypeError("decode() takes bytes")
        d = ctx.decode(a[0], a[1] if len(a) > 1 else None)
        return {"schema_id": d.schema_id, "subject": d.subject, "version": d.version, "data": d.data}
    if method == "log":
        arity(1, 1)
        ctx.log(_str(a[0], "message")[:2000])
        return None
    if method == "emit":
        arity(3, 3)
        ctx.emit(_str(a[0], "kind"), _str(a[1], "effect_id"), _payload(a[2]))
        return None
    raise _Protocol(f"the handler asked for an operation that does not exist: {method!r}")
