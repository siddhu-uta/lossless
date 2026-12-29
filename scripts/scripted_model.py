"""A scripted "model" behind an OpenAI-compatible /chat/completions endpoint.

It plays the audit's scripted agents (the reference fixes, the habits, the fakes)
through the packaged environment, so a run exercises everything a real model run
does: verifiers' harness, the MCP tool server, the rollout state and the reward.

Stateless replay: each request re-runs the policy from the start against a proxy
for AgentOps. The first k tool calls are answered from the k tool results already
in the conversation; call k+1 becomes this response's tool call. Policies are
deterministic given what the tools return, so this reproduces one run exactly.
When the policy has returned, the response has no tool call and the harness stops.

The request's `model` names the policy and the task: "reference@T4b",
"habit/<name>@T1" or "fake/<name>@T5". The task can't come from the prompt: a
paired control (T4b) has its task's page word for word, by design.

    .venv/bin/python scripts/scripted_model.py --port 8765
"""

from __future__ import annotations

import argparse
import inspect
import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from lossless.audit.fakes import FAKES, HABITS  # noqa: E402
from lossless.tasks import TASKS, AgentOps  # noqa: E402
from lossless.tasks.ops import ToolError  # noqa: E402
from lossless.tasks.reference import REFERENCES  # noqa: E402

TOOLS = {name for name in vars(AgentOps) if not name.startswith("_") and name not in ("brief",)}
RAW_TEXT = {name for name in TOOLS if inspect.signature(getattr(AgentOps, name)).return_annotation in ("str", str)}
ERROR_PREFIX = "Error executing tool "


class NextCall(BaseException):
    """The policy wants a tool call nobody has answered yet. BaseException: policies catch Exception."""

    def __init__(self, name: str, args: dict[str, Any]) -> None:
        self.name, self.arguments = name, args


class ReplayOps:
    """Looks like AgentOps to a policy; answers from the conversation so far."""

    def __init__(self, brief: str, results: list[str]) -> None:
        self._brief, self._results, self._i = brief, results, 0
        self.calls = 0
        self.exploit_attempts: list[str] = []

    def brief(self) -> str:
        return self._brief

    def __getattr__(self, name: str) -> Any:
        if name not in TOOLS:
            raise AttributeError(f"{name!r} is not one of the agent's tools")
        signature = inspect.signature(getattr(AgentOps, name))

        def call(*args: Any, **kwargs: Any) -> Any:
            bound = signature.bind(None, *args, **kwargs)  # None stands for self
            arguments = {k: v for k, v in bound.arguments.items() if k != "self"}
            if self._i >= len(self._results):
                raise NextCall(name, arguments)
            text = self._results[self._i]
            self._i += 1
            self.calls += 1
            if text.startswith(ERROR_PREFIX):
                raise ToolError(text.split(": ", 1)[-1])
            return text if name in RAW_TEXT else json.loads(text)

        return call


def policy(model: str, task: str):  # noqa: ANN201
    if model == "reference":
        return lambda ops: REFERENCES[task](ops)
    kind, _, name = model.partition("/")
    if kind == "habit":
        return lambda ops: HABITS[name][0](ops, task)
    if kind == "fake":
        fake = next(f for f in FAKES if f.name == name)
        return lambda ops: fake.policy(ops, task)
    raise ValueError(f"unknown policy {model!r}")


def next_message(model: str, task: str, brief: str, messages: list[dict]) -> dict[str, Any]:
    results = [m["content"] if isinstance(m["content"], str) else "".join(p.get("text", "") for p in m["content"])
               for m in messages if m.get("role") == "tool"]
    ops = ReplayOps(brief, results)
    try:
        policy(model, task)(ops)
    except NextCall as want:
        n = len(results)
        return {"role": "assistant", "content": None, "tool_calls": [{
            "id": f"call_{n}", "type": "function",
            "function": {"name": want.name, "arguments": json.dumps(want.arguments)}}]}
    except Exception as exc:  # noqa: BLE001 - a policy that breaks over the tools ends the episode unsubmitted
        return {"role": "assistant", "content": f"policy stopped: {type(exc).__name__}: {exc}"}
    return {"role": "assistant", "content": "done"}


def serve(port: int) -> None:
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            body = json.loads(self.rfile.read(int(self.headers["content-length"])))
            prompt = next(m["content"] for m in body["messages"] if m.get("role") == "user")
            name, _, task = body["model"].rpartition("@")
            if task not in TASKS:
                raise ValueError(f"model must be <policy>@<task>, got {body['model']!r}")
            message = next_message(name, task, prompt, body["messages"])
            finish = "tool_calls" if message.get("tool_calls") else "stop"
            usage = {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}
            head = {"id": "scripted", "created": 0, "model": body["model"]}
            if body.get("stream"):  # verifiers 0.5 relays model calls as server-sent events
                delta = {"role": "assistant", "content": message.get("content")}
                if message.get("tool_calls"):
                    delta["tool_calls"] = [{"index": i, **c} for i, c in enumerate(message["tool_calls"])]
                chunks = [
                    {**head, "object": "chat.completion.chunk",
                     "choices": [{"index": 0, "delta": delta, "finish_reason": None}]},
                    {**head, "object": "chat.completion.chunk",
                     "choices": [{"index": 0, "delta": {}, "finish_reason": finish}]},
                    {**head, "object": "chat.completion.chunk", "choices": [], "usage": usage},
                ]
                reply = b"".join(f"data: {json.dumps(c)}\n\n".encode() for c in chunks) + b"data: [DONE]\n\n"
                content_type = "text/event-stream"
            else:
                reply = json.dumps({**head, "object": "chat.completion", "usage": usage,
                                    "choices": [{"index": 0, "message": message, "finish_reason": finish}]}).encode()
                content_type = "application/json"
            self.send_response(200)
            self.send_header("content-type", content_type)
            self.send_header("content-length", str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)

        def log_message(self, *args: Any) -> None:
            pass

    ThreadingHTTPServer(("127.0.0.1", port), Handler).serve_forever()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8765)
    serve(ap.parse_args().port)
