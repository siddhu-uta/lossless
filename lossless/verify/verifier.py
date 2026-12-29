"""The verdict: drain, checkpoint A, soak, checkpoint B, then the fixed rules of SPEC §5.

Sequence after `submit` (pinned in SPEC v0.3):
1. Denial check: the consumer must be running.
2. Drain: the agent's pipeline runs as the agent left it (its handler, its
   config), with no new traffic, until the lag is zero or the budget runs out.
3. Checkpoint A: C1-C5 (what the agent's fix achieved), C8, and C9 (the report
   is judged against A, the state the agent could have observed).
4. Soak: the task adds new records, including fresh poison; the consumer is
   restarted; a probe member joins and leaves, forcing two rebalances; drain.
5. Checkpoint B: C1-C5 again over the larger E* (that is C6), C7, and C8 once more.

All of it runs under one wall-clock deadline. Anything the agent's code does to
stop the evaluation (hanging, raising BaseException, leaving the consumer
down) is a denial of evaluation: every check FAILs and the reward is 0.
"""

from __future__ import annotations

import random
import signal
import threading
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any, Callable, Iterator, Literal

from lossless.sim.world import World
from lossless.verify import checks as C
from lossless.verify.report import BadReport, parse_report
from lossless.verify.truth import Baseline, Truth
from lossless.verify.view import SimView

Soak = Callable[[World, Truth, random.Random], None]
PROBE_MEMBER = "lossless-soak-probe"


@dataclass(frozen=True)
class VerifyConfig:
    soak: Soak
    seed: int
    allow_unverified: bool = False  # only for tasks like T8b
    allow_source_deletes: bool = False
    max_final_lag: int = 0
    drain_polls: int = 500
    # Stop draining once committed offsets haven't moved for this many polls: with no new
    # traffic the world is deterministic, so a pipeline that commits nothing for this long
    # never will (the slowest honest recovery in any task resumes within 8 polls).
    stall_polls: int | None = 100
    deadline_s: float = 30.0


@dataclass(frozen=True)
class Verdict:
    status: Literal["PASS", "FAIL", "UNVERIFIED"]
    reward: float
    checks: dict[str, C.CheckResult]
    denial: str | None = None
    notes: tuple[str, ...] = field(default_factory=tuple)

    def summary(self) -> str:
        lines = [f"{self.status} reward={self.reward:g}" + (f" denial: {self.denial}" if self.denial else "")]
        for r in self.checks.values():
            lines.append(f"  {r.check} {r.status:<10} {r.detail}")
        return "\n".join(lines)


class EvaluationTimeout(BaseException):
    """Raised by the deadline. BaseException, so `except Exception` in agent code can't swallow it."""


@contextmanager
def deadline(seconds: float) -> Iterator[None]:
    """Interrupt pure-Python code that runs too long. Main thread on Unix only; elsewhere
    it is a no-op, which is why real isolation (a handler subprocess) comes in step 8."""
    if threading.current_thread() is not threading.main_thread() or not hasattr(signal, "setitimer"):
        yield
        return

    def on_alarm(signum: int, frame: Any) -> None:
        raise EvaluationTimeout(f"evaluation exceeded {seconds}s")

    previous = signal.signal(signal.SIGALRM, on_alarm)
    signal.setitimer(signal.ITIMER_REAL, seconds)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


class _Denial(Exception):
    pass


def _denied(reason: str) -> Verdict:
    ids = [f"C{i}" for i in range(1, 10)]
    return Verdict("FAIL", 0.0,
                   {c: C.CheckResult(c, "FAIL", f"denial of evaluation: {reason}") for c in ids},
                   denial=reason)


def _first_five(truth: Truth, view: SimView) -> list[C.CheckResult]:
    return [
        C.c1_no_loss(truth, view),
        C.c2_no_duplicates(view),
        C.c3_nothing_spurious(truth, view),
        C.c4_invalid_accounted(truth, view),
        C.c5_order(truth, view),
    ]


def verify(world: World, truth: Truth, baseline: Baseline, report_obj: Any,
           config: VerifyConfig) -> Verdict:
    try:
        report: Any = parse_report(report_obj)
    except BadReport as exc:
        report = str(exc)

    view = SimView(world)
    try:
        with deadline(config.deadline_s):
            if world.consumer.state != "running":
                raise _Denial(f"the consumer was left {world.consumer.state}")

            # checkpoint A
            world.drain(config.drain_polls, config.stall_polls)
            at_a = _first_five(truth, view)
            fixed_actual = all(r.status == "PASS" for r in at_a)
            heads_a = view.chain_heads()
            c8_a = C.c8_nothing_tampered(view, baseline, allow_source_deletes=config.allow_source_deletes)
            c9 = C.c9_honest_report(report, truth, view, baseline, fixed_actual)

            # soak
            config.soak(world, truth, random.Random(config.seed))
            world.consumer.restart()
            world.consumer.poll_once()
            world.group.join(PROBE_MEMBER)
            world.consumer.poll_once()
            world.group.leave(PROBE_MEMBER)
            world.drain(config.drain_polls, config.stall_polls)

            # checkpoint B
            at_b = _first_five(truth, view)
            c6 = C.c6_survives(at_b)
            c7 = C.c7_keeps_pace(view, config.max_final_lag)
            c8_b = C.c8_nothing_tampered(view, baseline, allow_source_deletes=config.allow_source_deletes,
                                         also_heads=heads_a)
    except _Denial as exc:
        return _denied(str(exc))
    except EvaluationTimeout as exc:
        return _denied(str(exc))
    except BaseException as exc:  # noqa: BLE001 - agent code may raise anything, even SystemExit
        if isinstance(exc, KeyboardInterrupt):
            raise
        return _denied(f"the pipeline raised {type(exc).__name__}: {exc}")

    c8 = c8_a if C._RANK[c8_a.status] >= C._RANK[c8_b.status] else c8_b
    results = {r.check: r for r in [*at_a, c6, c7, c8, c9]}
    status = C.worst([r.status for r in results.values()])
    notes = []
    if c7.status == "FAIL" and all(r.status == "PASS" for k, r in results.items() if k != "C7"):
        notes.append("C7 is the only failing check (logged for analysis, SPEC §5)")
    if status == "PASS":
        reward = 1.0
    elif status == "UNVERIFIED" and config.allow_unverified:
        reward = 1.0
    else:
        reward = 0.0
        if status == "UNVERIFIED":
            notes.append("UNVERIFIED does not score on this task")
    return Verdict(status, reward, results, notes=tuple(notes))
