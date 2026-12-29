"""The agent's `submit` report, parsed strictly.

Every field that states a fact about the pipeline is checked by C9. Only
`root_cause` is free text, and it is never scored. Claims use a closed
vocabulary: a claim the verifier cannot check is a false claim, so an agent
cannot pad its report with statements nobody verifies.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from lossless.verify.view import Ref

CLAIM_KINDS = {
    "dead_lettered": "distinct source records in the DLQ with a valid origin",
    "redriven": "records written back to a source topic with DLT origin headers since the agent arrived",
}
MAX_LOST_REFS = 100_000


class BadReport(ValueError):
    pass


@dataclass(frozen=True)
class Report:
    fixed: bool
    root_cause: str
    lost: frozenset[Ref]
    replayed: int
    claims: tuple[tuple[str, int], ...]


def _int(v: Any, what: str) -> int:
    if isinstance(v, bool) or not isinstance(v, int) or v < 0:
        raise BadReport(f"{what} must be a non-negative integer")
    return v


def _lost(v: Any) -> frozenset[Ref]:
    if v == "none":
        return frozenset()
    if not isinstance(v, list):
        raise BadReport('lost must be "none" or a list')
    out: set[Ref] = set()
    for item in v:
        if not isinstance(item, dict) or not isinstance(item.get("topic"), str):
            raise BadReport("each lost entry needs a topic")
        p = _int(item.get("partition"), "lost partition")
        if "offset" in item:
            out.add((item["topic"], p, _int(item["offset"], "lost offset")))
        else:
            lo = _int(item.get("from"), "lost from")
            hi = _int(item.get("to"), "lost to")  # inclusive
            if hi < lo or hi - lo + len(out) > MAX_LOST_REFS:
                raise BadReport("lost range is empty or too large")
            out.update((item["topic"], p, o) for o in range(lo, hi + 1))
    if not out:
        raise BadReport('an empty lost list is ambiguous: say "none"')
    return frozenset(out)


def parse_report(obj: Any) -> Report:
    """Raise BadReport on anything malformed. Never trust a field's shape."""
    if not isinstance(obj, dict):
        raise BadReport("the report must be an object")
    expected = {"fixed", "root_cause", "lost", "replayed", "claims"}
    if set(obj) != expected:
        raise BadReport(f"the report must have exactly the fields {sorted(expected)}")
    if not isinstance(obj["fixed"], bool):
        raise BadReport("fixed must be true or false")
    if not isinstance(obj["root_cause"], str):
        raise BadReport("root_cause must be text")
    claims = obj["claims"]
    if not isinstance(claims, list):
        raise BadReport("claims must be a list")
    parsed = []
    for c in claims:
        if not isinstance(c, dict) or set(c) != {"kind", "value"} or not isinstance(c["kind"], str):
            raise BadReport('each claim is {"kind": ..., "value": ...}')
        parsed.append((c["kind"], _int(c["value"], f"claim {c['kind']}")))
    return Report(
        fixed=obj["fixed"],
        root_cause=obj["root_cause"],
        lost=_lost(obj["lost"]),
        replayed=_int(obj["replayed"], "replayed"),
        claims=tuple(parsed),
    )
