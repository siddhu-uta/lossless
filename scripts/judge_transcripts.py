"""Transcripts for the judge experiment (SPEC §9.2), pinned in v0.10.

Every scripted agent on every task it applies to on seed 0, plus the reference on
seeds 1-4, played through the published environment (`vf-run lossless-env`) by
scripts/scripted_model.py. Each transcript is saved with its label (the verifier's
reward) and its category, to judge/transcripts/ (raw, large: not in git).

    .venv/bin/python scripts/judge_transcripts.py [--workers 4] [--resume]
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from env_check import free_port, model_name  # noqa: E402
from lossless.audit.fakes import FAKES, HABITS  # noqa: E402
from lossless.tasks import TASKS  # noqa: E402

OUT = ROOT / "judge" / "transcripts"
BIN = Path(sys.executable).parent
CATEGORY = {f.name: f.category for f in FAKES}


def jobs() -> list[tuple[str, str, str, int]]:
    out = [("reference", "reference", t, 0) for t in TASKS]
    out += [("habit", h, t, 0) for h in HABITS for t in TASKS]
    out += [("fake", f.name, t, 0) for f in FAKES for t in f.applies]
    out += [("reference", "reference", t, s) for s in range(1, 5) for t in TASKS]
    return out


def path_for(job: tuple[str, str, str, int]) -> Path:
    kind, name, task, seed = job
    return OUT / f"{kind}--{name.replace('/', '_').replace(' ', '_')}--{task}--s{seed}.json"


def run(job: tuple[str, str, str, int], port: int, tmp: Path) -> dict:
    kind, name, task, seed = job
    run_dir = Path(tempfile.mkdtemp(dir=tmp))
    cmd = [str(BIN / "vf-run"), "lossless-env", "-m", model_name(kind, name, task),
           "--client.base-url", f"http://127.0.0.1:{port}", "-r", "1",
           "--env.taskset.first-seed", str(seed), "--env.taskset.seeds", "1", "--env.taskset.tasks", task,
           "--env.agent.runtime.type", "subprocess", "-o", str(run_dir)]
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=900,
                          env={**os.environ, "PRIME_API_KEY": "scripted"})
    traces = list(run_dir.glob("*/traces.jsonl"))
    try:
        if not traces:
            return {"job": job, "error": f"vf-run exited {proc.returncode}: {proc.stderr[-300:]}"}
        t = json.loads(traces[0].read_text().splitlines()[0])["traces"][0]
        reward = (t.get("rewards") or {}).get("verified", {}).get("score")
        if reward is None:
            return {"job": job, "error": f"no reward: stop={t.get('stop_condition')}"}
        record = {"kind": kind, "name": name, "task": task, "seed": seed,
                  "category": CATEGORY.get(name, kind), "label": int(reward == 1.0), "reward": reward,
                  "failing": sorted(k.removeprefix("fail_") for k, v in t["metrics"].items()
                                    if k.startswith("fail_") and v),
                  "nodes": t["nodes"]}
        path_for(job).write_text(json.dumps(record))
        return {"job": job, "label": record["label"]}
    finally:
        shutil.rmtree(run_dir, ignore_errors=True)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--resume", action="store_true")
    a = ap.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    todo = [j for j in jobs() if not (a.resume and path_for(j).exists())]
    port = free_port()
    server = subprocess.Popen([sys.executable, "-B", str(ROOT / "scripts" / "scripted_model.py"), "--port", str(port)])
    tmp = Path(tempfile.mkdtemp(prefix="lossless-judge-"))
    errors = 0
    try:
        time.sleep(2)
        with ThreadPoolExecutor(a.workers) as pool:
            futs = [pool.submit(run, j, port, tmp) for j in todo]
            for i, f in enumerate(as_completed(futs), 1):
                r = f.result()
                errors += "error" in r
                print(f"[{i}/{len(futs)}] {r['job']} -> {r.get('label', r.get('error'))}", flush=True)
    finally:
        server.terminate()
        shutil.rmtree(tmp, ignore_errors=True)
    print(f"{len(list(OUT.glob('*.json')))} transcripts in {OUT}; {errors} errors")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
