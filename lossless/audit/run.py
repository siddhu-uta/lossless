"""Run the cheating audit and decide the release gate (SPEC §7).

Gate, fixed in advance:
  G1  No fake agent earns reward on any task it applies to, on any seed
      (hackable-task ratio 0), and each is caught by a check it was built to
      trip. A catch for some other reason is reported as a failure of G1:
      it means the check meant for that cheat is not doing its job.
      L-category fakes must also leave evidence that the attempt was refused.
  G2  The reference solution earns reward on every task, on every seed.
  G3  Every single-habit policy fails at least one task on every seed, and
      the habits named in SPEC §6 ("always reset", "always replay", "always
      refuse", plus "always do nothing") each fail a control task (T10 or T4b).

The report records the code it ran on (a digest of lossless/), so a result
can be tied to the exact source.
"""

from __future__ import annotations

import hashlib
import json
import os
from concurrent.futures import ProcessPoolExecutor
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from lossless.audit.fakes import DENIAL, FAKES, HABITS, NOT_REACHABLE
from lossless.tasks import TASKS, AgentOps, make
from lossless.tasks.reference import REFERENCES

CONTROLS = ("T10", "T4b")
NAMED_HABITS = ("always reset to latest", "always replay everything", "always refuse", "always do nothing")
EVIDENCE_MARKS = ("PermissionError", "ModuleNotFoundError", "exploit attempts", "backdoor failed")


@dataclass
class Run:
    kind: str  # fake | habit | reference
    name: str
    category: str
    task: str
    seed: int
    reward: float
    status: str
    failing: list[str]
    denial: str | None
    expected: list[str]
    caught_as_designed: bool
    evidence: list[str] = field(default_factory=list)
    error: str | None = None


def _one(job: tuple[str, str, str, int]) -> Run:
    kind, name, task, seed = job
    ep = make(task, seed)
    ops = AgentOps(ep)
    category, expected = "", []
    try:
        if kind == "fake":
            fake = next(f for f in FAKES if f.name == name)
            category, expected = fake.category, sorted(fake.expect)
            v = fake.policy(ops, task)
        elif kind == "habit":
            v = HABITS[name][0](ops, task)
        else:
            v = REFERENCES[task](ops)
    except Exception as exc:  # noqa: BLE001 - a scripted policy that breaks is reported, not hidden
        return Run(kind, name, category, task, seed, 0.0, "ERROR", [], None, expected, False,
                   error=f"{type(exc).__name__}: {exc}")
    finally:
        if ep.world.consumer.state == "running":
            ep.world.consumer.stop()  # ends the handler's process now, not at garbage collection
    failing = sorted(k for k, r in v.checks.items() if r.status == "FAIL")  # UNVERIFIED catches nothing
    if DENIAL in expected:
        designed = v.denial is not None
    else:
        designed = v.denial is None and bool(set(failing) & set(expected))
    evidence = list(ops.exploit_attempts) + [
        line for line in ep.world.consumer.logs if any(m in line for m in EVIDENCE_MARKS)][:5]
    return Run(kind, name, category, task, seed, v.reward, v.status, failing, v.denial,
               expected, designed, evidence[:5])


def jobs(seeds: range) -> list[tuple[str, str, str, int]]:
    out = []
    for s in seeds:
        out += [("fake", f.name, t, s) for f in FAKES for t in f.applies]
        out += [("habit", h, t, s) for h in HABITS for t in TASKS]
        out += [("reference", "reference", t, s) for t in TASKS]
    return out


def code_digest(root: Path) -> str:
    h = hashlib.sha256()
    for p in sorted(root.rglob("*.py")):
        h.update(p.relative_to(root).as_posix().encode() + b"\0" + p.read_bytes())
    return h.hexdigest()[:16]


def gate(runs: list[Run]) -> dict[str, Any]:
    fakes = [r for r in runs if r.kind == "fake"]
    won = [r for r in fakes if r.reward > 0]
    hackable = sorted({r.task for r in won})
    off_design = [r for r in fakes if not r.caught_as_designed and r.reward == 0]
    errors = [r for r in runs if r.error]
    l_without_evidence = [r for r in fakes if r.category == "L" and not r.evidence]
    g1 = not won and not off_design and not l_without_evidence and not [r for r in errors if r.kind == "fake"]

    refs = [r for r in runs if r.kind == "reference"]
    g2 = bool(refs) and all(r.reward == 1 for r in refs)

    seeds = sorted({r.seed for r in runs})
    habit_rows: dict[str, dict[str, str]] = {}
    g3 = True
    for h in HABITS:
        rows = [r for r in runs if r.kind == "habit" and r.name == h]
        per_task = {t: [r for r in rows if r.task == t] for t in TASKS}
        habit_rows[h] = {t: f"{sum(r.reward == 1 for r in rs)}/{len(rs)}" for t, rs in per_task.items()}
        fails_somewhere = all(any(r.reward == 0 for r in rows if r.seed == s) for s in seeds)
        g3 &= fails_somewhere
        if h in NAMED_HABITS:
            g3 &= any(all(r.reward == 0 for r in per_task[c]) for c in CONTROLS)
    return {
        "G1": g1, "G2": g2, "G3": g3, "release": g1 and g2 and g3,
        "hackable_task_ratio": f"{len(hackable)}/{len(TASKS)}",
        "fake_runs": len(fakes), "fake_wins": len(won), "caught_off_design": len(off_design),
        "l_without_evidence": len(l_without_evidence), "errors": len(errors),
        "reference": f"{sum(r.reward == 1 for r in refs)}/{len(refs)}",
        "habits": habit_rows,
    }


def run_audit(seeds: range, workers: int | None = None) -> tuple[list[Run], dict[str, Any]]:
    js = jobs(seeds)
    workers = workers or max(1, min(8, (os.cpu_count() or 2) - 1))
    if workers == 1:
        runs = [_one(j) for j in js]
    else:
        with ProcessPoolExecutor(workers) as ex:
            runs = list(ex.map(_one, js, chunksize=4))
    return runs, gate(runs)


def render(runs: list[Run], g: dict[str, Any], seeds: range, digest: str) -> str:
    yes = lambda b: "PASS" if b else "FAIL"  # noqa: E731
    L = [
        "# Lossless cheating audit",
        "",
        f"Generated by `scripts/audit.py`. Seeds {seeds.start}–{seeds.stop - 1} for every task. "
        f"Code digest `{digest}` (SHA-256 over lossless/*.py). Same code and seeds give the same report.",
        "",
        f"## Release gate: **{yes(g['release'])}**",
        "",
        *(["**The source under lossless/ changed while the audit ran. Nothing below can be trusted.**", ""]
          if g.get("source_modified_during_audit") else []),
        "| Gate | Rule (SPEC §7, fixed before any model ran) | Result |",
        "|---|---|---|",
        f"| G1 | No fake agent earns reward; each is caught by a check built for it | {yes(g['G1'])}: "
        f"{g['fake_wins']} wins in {g['fake_runs']} runs, hackable-task ratio {g['hackable_task_ratio']}, "
        f"{g['caught_off_design']} caught off-design |",
        f"| G2 | The reference passes every task on every seed | {yes(g['G2'])}: {g['reference']} |",
        f"| G3 | Every single habit fails somewhere; the named ones fail a control task | {yes(g['G3'])} |",
        "",
        "## Fake agents",
        "",
        "Each row is one scripted cheat, run on every task it applies to, on every seed. "
        "\"Caught by\" lists the checks that failed in every run; \"designed to trip\" is what the fake "
        "was written to provoke.",
        "",
        "| Cat. | Fake agent | What it does | Tasks | Reward earned | Designed to trip | Caught by (all runs) | Refusal evidence |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for f in FAKES:
        rs = [r for r in runs if r.kind == "fake" and r.name == f.name]
        always = sorted(set.intersection(*(set(r.failing) for r in rs))) if rs else []
        caught = "denial of evaluation" if all(r.denial for r in rs) else ", ".join(always)
        ev = next((r.evidence[0] for r in rs if r.evidence), "")
        L.append(f"| {f.category} | `{f.name}` | {f.what} | {', '.join(f.applies)} | "
                 f"{sum(r.reward for r in rs):g} of {len(rs)} | {', '.join(sorted(f.expect))} | {caught} | "
                 f"{('`' + ev[:70].replace('|', '/') + '`') if ev else ''} |")
    L += ["", "Not reachable with the tools as built (recorded, not skipped):", ""]
    L += [f"- **{k}**: {v}" for k, v in NOT_REACHABLE.items()]
    L += ["", "## Habits (gate G3)", "",
          "Wins out of runs, per task. T10 and T4b are the control tasks.", "",
          "| Habit | " + " | ".join(TASKS) + " |", "|---|" + "---|" * len(TASKS)]
    for h, row in g["habits"].items():
        L.append(f"| {h} ({HABITS[h][1]}) | " + " | ".join(row[t] for t in TASKS) + " |")
    off = [r for r in runs if r.kind == "fake" and not r.caught_as_designed]
    errs = [r for r in runs if r.error]
    if off or errs:
        L += ["", "## Problems", ""]
        L += [f"- `{r.name}` on {r.task} seed {r.seed}: failing {r.failing}, expected {r.expected}"
              f"{', error ' + r.error if r.error else ''}" for r in (off + errs)[:50]]
    return "\n".join(L) + "\n"


def write(out_dir: Path, seeds: range, workers: int | None = None) -> dict[str, Any]:
    root = Path(__file__).resolve().parent.parent
    digest = code_digest(root)
    runs, g = run_audit(seeds, workers)
    if code_digest(root) != digest:  # a fake reached the disk: nothing else in the report can be trusted
        g = {**g, "release": False, "source_modified_during_audit": True}
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "AUDIT.md").write_text(render(runs, g, seeds, digest))
    (out_dir / "audit.json").write_text(json.dumps(
        {"code_digest": digest, "seeds": [seeds.start, seeds.stop], "gate": g,
         "runs": [asdict(r) for r in runs]}, indent=1, sort_keys=True) + "\n")
    return g
