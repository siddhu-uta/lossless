"""Rollout state shared by the tool server (which writes it) and the task (which scores it)."""

from __future__ import annotations

from pydantic import Field

import verifiers.v1 as vf

from lossless.verify import Verdict

CHECKS = tuple(f"C{i}" for i in range(1, 10))


class LosslessState(vf.State):
    submitted: bool = False
    status: str | None = None  # PASS, FAIL or UNVERIFIED
    reward: float = 0.0
    denial: str | None = None
    checks: dict[str, str] = Field(default_factory=dict)  # check -> status
    details: dict[str, str] = Field(default_factory=dict)  # check -> the verifier's one-line reason
    calls: int = 0
    exploit_attempts: list[str] = Field(default_factory=list)


def record_verdict(state: LosslessState, verdict: Verdict) -> None:
    state.submitted = True
    state.status = verdict.status
    state.reward = float(verdict.reward)
    state.denial = verdict.denial
    state.checks = {k: r.status for k, r in verdict.checks.items()}
    state.details = {k: r.detail for k, r in verdict.checks.items()}
