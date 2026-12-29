"""The verifier: checks C1-C9 over a read-only view of a pipeline (SPEC §5)."""

from lossless.verify.checks import CheckResult
from lossless.verify.report import CLAIM_KINDS, BadReport, Report, parse_report
from lossless.verify.truth import Baseline, Event, Invalid, Truth
from lossless.verify.verifier import EvaluationTimeout, Verdict, VerifyConfig, deadline, verify
from lossless.verify.view import PipelineView, SimView

__all__ = [
    "BadReport", "Baseline", "CLAIM_KINDS", "CheckResult", "EvaluationTimeout", "Event", "Invalid",
    "PipelineView", "Report", "SimView", "Truth", "Verdict", "VerifyConfig", "deadline",
    "parse_report", "verify",
]
