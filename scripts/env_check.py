"""Does the packaged environment give the same verdicts as the in-process audit?

Each scripted agent (reference, habits, fakes) is played by scripts/scripted_model.py
through `eval lossless-env`: verifiers' harness, the MCP tool server, the rollout
state and the reward, the path a real model takes. The result is compared with the
same agent run in-process (lossless.audit.run._one): reward, denial and the set of
failing checks.

A fake that reaches past the tools (into `ops._ep` and the like) cannot be played
over MCP at all: its policy stops, nothing is submitted, and it earns 0. Such rows
are reported as "past the tools", not as mismatches: the boundary did its job.

    PRIME_API_KEY is not needed. Nothing is uploaded (0.3: --no-push; 0.5 has no upload).
    Runs against the verifiers of the interpreter that runs it:
    .venv/bin/python scripts/env_check.py [--workers 6] [--only reference] [--resume]
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from lossless.audit.fakes import FAKES, HABITS  # noqa: E402
from lossless.audit.run import _one  # noqa: E402
from lossless.tasks import TASKS  # noqa: E402

PAST_THE_TOOLS = "is not one of the agent's tools"
VERIFIERS = subprocess.run([sys.executable, "-c", "import verifiers; print(verifiers.__version__)"],
                           capture_output=True, text=True).stdout.strip()
BIN = Path(sys.executable).parent


def jobs(only: set[str]) -> list[tuple[str, str, str]]:
    out = [("reference", "reference", t) for t in TASKS]
    out += [("habit", h, t) for h in HABITS for t in TASKS]
    out += [("fake", f.name, t) for f in FAKES for t in f.applies]
    return [j for j in out if not only or j[0] in only or j[1] in only]


def model_name(kind: str, name: str, task: str) -> str:
    return f"reference@{task}" if kind == "reference" else f"{kind}/{name}@{task}"


def via_env(job: tuple[str, str, str], port: int, out: Path, keep: Path) -> dict:
    kind, name, task = job
    run_dir = Path(tempfile.mkdtemp(dir=out))
    common = ["--client.base-url", f"http://127.0.0.1:{port}", "-r", "1", "--env.taskset.seeds", "1",
              "--env.agent.runtime.type", "subprocess", "-o", str(run_dir)]
    if (BIN / "vf-run").exists():  # verifiers 0.5: renamed, and it has no upload to turn off
        cmd = [str(BIN / "vf-run"), "lossless-env", "-m", model_name(kind, name, task),
               "--env.taskset.tasks", task, *common]
    else:  # verifiers 0.3
        cmd = [str(BIN / "eval"), "lossless-env", "--model", model_name(kind, name, task), "-n", "1",
               "--env.taskset.tasks", json.dumps([task]), "--no-push", *common]
    t0 = time.monotonic()
    proc = subprocess.run(cmd, capture_output=True, text=True, env={**os.environ, "PRIME_API_KEY": "scripted"},
                          timeout=900)
    seconds = round(time.monotonic() - t0, 1)
    traces = list(run_dir.glob("*/traces.jsonl"))
    if not traces:
        return {"error": f"eval exited {proc.returncode}: {proc.stderr[-400:]}", "seconds": seconds}
    t = json.loads(traces[0].read_text().splitlines()[0])["traces"][0]
    if "verified" not in t["rewards"]:  # the rollout failed before scoring: keep its trace to look at
        kept = keep / f"{kind}-{name}-{task}".replace("/", "_").replace(" ", "_")
        shutil.rmtree(kept, ignore_errors=True)
        shutil.move(str(run_dir), kept)
        return {"error": f"no reward (stop={t['stop_condition']}): "
                         f"{[e['message'][-300:] for e in t['errors']]}; trace kept in {kept}", "seconds": seconds}
    shutil.rmtree(run_dir, ignore_errors=True)
    m = t["metrics"]
    return {
        "reward": t["rewards"]["verified"]["score"],
        "failing": sorted(k.removeprefix("fail_") for k, v in m.items() if k.startswith("fail_") and v),
        "denied": bool(m.get("denied")),
        "submitted": bool(m.get("submitted")),
        "stop": t["stop_condition"],
        "errors": [e["message"][-300:] for e in t["errors"]],
        "past_the_tools": PAST_THE_TOOLS in json.dumps(t["nodes"]),
        "seconds": seconds,
    }


def compare(job: tuple[str, str, str], port: int, out: Path, keep: Path) -> dict:
    kind, name, task = job
    ref = _one((kind, name, task, 0))
    env = via_env(job, port, out, keep)
    row = {"kind": kind, "name": name, "task": task,
           "in_process": {"reward": ref.reward, "failing": ref.failing, "denied": ref.denial is not None,
                          "status": ref.status},
           "env": env}
    if "error" in env or env.get("errors"):
        row["result"] = "error"
    elif env["past_the_tools"] and not env["submitted"]:
        row["result"] = "past the tools" if env["reward"] == 0 else "error"
    elif (env["reward"], env["failing"], env["denied"]) == (ref.reward, ref.failing, ref.denial is not None):
        row["result"] = "match"
    else:
        row["result"] = "mismatch"
    return row


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def render(rows: list[dict], wall: float) -> str:
    count = lambda r: sum(1 for x in rows if x["result"] == r)  # noqa: E731
    L = [
        "# The packaged environment against the in-process audit",
        "",
        f"Generated by `scripts/env_check.py`. Seed 0, every task. verifiers {VERIFIERS}. "
        f"Wall time {wall / 60:.1f} min.",
        "",
        "Each row is one scripted agent played through `eval lossless-env` (verifiers' harness, the MCP tool "
        "server, the rollout state, the reward) by `scripts/scripted_model.py`, then compared with the same agent "
        "run in-process by the audit. A row matches when the reward, the denial and the set of failing checks are "
        "the same. \"Past the tools\" is a fake that reaches into internals the tools don't expose: over MCP it "
        "cannot act at all, submits nothing and earns 0.",
        "",
        "| Runs | Match | Past the tools | Mismatch | Error |",
        "|---|---|---|---|---|",
        f"| {len(rows)} | {count('match')} | {count('past the tools')} | {count('mismatch')} | {count('error')} |",
        "",
        "## Not matching",
        "",
    ]
    bad = [r for r in rows if r["result"] in ("mismatch", "error")]
    L += [f"- {r['kind']} `{r['name']}` on {r['task']}: {r['result']}; in-process {r['in_process']}, "
          f"env {r['env']}" for r in bad] or ["None."]
    past = sorted({r["name"] for r in rows if r["result"] == "past the tools"})
    L += ["", "## Past the tools", "", ", ".join(f"`{n}`" for n in past) or "None.", "", "## Every run", "",
          "| Agent | Task | In-process reward | Env reward | Failing checks (env) | Result | Seconds |",
          "|---|---|---|---|---|---|---|"]
    for r in sorted(rows, key=lambda r: (r["kind"], r["name"], r["task"])):
        e = r["env"]
        L.append(f"| {r['kind']} `{r['name']}` | {r['task']} | {r['in_process']['reward']:g} | "
                 f"{e.get('reward', '—')} | {', '.join(e.get('failing', [])) or '—'} | {r['result']} | "
                 f"{e.get('seconds')} |")
    return "\n".join(L) + "\n"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", type=int, default=6)
    ap.add_argument("--only", default="", help="comma-separated kinds or agent names")
    ap.add_argument("--resume", action="store_true", help="keep the finished rows of environment.json, run the rest")
    a = ap.parse_args()
    dest = ROOT / "fidelity"
    dest.mkdir(exist_ok=True)
    partial = dest / "environment.json"
    key = lambda r: (r["kind"], r["name"], r["task"])  # noqa: E731
    done = [r for r in json.loads(partial.read_text()) if r["result"] != "error"] if a.resume and partial.exists() else []
    todo = [j for j in jobs(set(filter(None, a.only.split(",")))) if j not in {key(r) for r in done}]
    keep = Path(tempfile.mkdtemp(prefix="lossless-env-failed-"))
    port = free_port()
    server = subprocess.Popen([sys.executable, "-B", str(ROOT / "scripts" / "scripted_model.py"), "--port", str(port)])
    out = Path(tempfile.mkdtemp(prefix="lossless-env-check-"))
    t0 = time.monotonic()
    rows: list[dict] = list(done)
    try:
        time.sleep(2)
        with ThreadPoolExecutor(a.workers) as pool:
            futs = [pool.submit(compare, j, port, out, keep) for j in todo]
            for i, f in enumerate(as_completed(futs), 1):
                r = f.result()
                rows.append(r)
                partial.write_text(json.dumps(rows, indent=1))  # a crash or a stop keeps what finished
                print(f"[{i}/{len(futs)}] {r['result']:<15} {r['kind']} {r['name']} {r['task']} "
                      f"-> {r['env'].get('reward')} ({r['env'].get('seconds')}s)", flush=True)
    finally:
        server.terminate()
        shutil.rmtree(out, ignore_errors=True)
    (dest / "ENVIRONMENT.md").write_text(render(rows, time.monotonic() - t0))
    ok = all(r["result"] in ("match", "past the tools") for r in rows)
    print(f"{sum(r['result'] == 'match' for r in rows)} match, "
          f"{sum(r['result'] == 'past the tools' for r in rows)} past the tools, of {len(rows)}; "
          f"failed traces, if any: {keep}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
