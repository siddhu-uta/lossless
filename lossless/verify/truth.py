"""Ground truth (E* and INVALID) and the baseline taken when the agent arrives.

The agent never sees either. Tasks fill `Truth` as they generate records: each
valid record is an Event with the effects a correct pipeline produces for it,
and each record that can never be processed goes in `invalid`. A redriven copy
of a record is the same Event (same effect ids), so E* is a set of effects, not
of offsets.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import Any

from lossless.sim.log import Headers, Record
from lossless.sim.store import Table
from lossless.verify.view import PipelineView, Ref

EffectKey = tuple[Table, str]  # (table, effect_id)


@dataclass(frozen=True)
class Event:
    ref: Ref  # where the record first landed in the source topic
    key: str | None
    # Expected effects. The payload lists the fields the task checks; a row may
    # carry extra fields, but every listed field must match exactly (C3).
    effects: tuple[tuple[EffectKey, tuple[tuple[str, Any], ...]], ...]

    def effect_map(self) -> dict[EffectKey, dict[str, Any]]:
        return {k: dict(p) for k, p in self.effects}


@dataclass(frozen=True)
class Invalid:
    ref: Ref
    key: bytes | None
    value: bytes | None
    headers: Headers


@dataclass
class Truth:
    # In production order (check C5 relies on it): tasks add each event as they produce it.
    events: dict[Ref, Event] = field(default_factory=dict)
    invalid: dict[Ref, Invalid] = field(default_factory=dict)
    # Events whose effects can never be produced (expired, no export): task T8b.
    unrecoverable: set[Ref] = field(default_factory=set)
    # When True, each key's ledger effects must appear in source order (C5).
    ordered: bool = False

    def add_event(self, ref: Ref, key: str | None,
                  effects: dict[EffectKey, dict[str, Any]]) -> Event:
        if ref in self.events or ref in self.invalid:
            raise ValueError(f"{ref} already has ground truth")
        ev = Event(ref, key, tuple(sorted((k, tuple(sorted(p.items()))) for k, p in effects.items())))
        self.events[ref] = ev
        return ev

    def add_invalid(self, record: Record) -> Invalid:
        ref = (record.topic, record.partition, record.offset)
        if ref in self.events or ref in self.invalid:
            raise ValueError(f"{ref} already has ground truth")
        inv = Invalid(ref, record.key, record.value, record.headers)
        self.invalid[ref] = inv
        return inv

    def mark_unrecoverable(self, ref: Ref) -> None:
        if ref not in self.events:
            raise ValueError(f"{ref} is not a known event")
        self.unrecoverable.add(ref)

    def expected(self) -> dict[EffectKey, dict[str, Any]]:
        out: dict[EffectKey, dict[str, Any]] = {}
        for ev in self.events.values():
            for k, p in ev.effect_map().items():
                if k in out and out[k] != p:
                    raise ValueError(f"effect {k} is expected with two different payloads")
                out[k] = p
        return out

    def owner(self) -> dict[EffectKey, Ref]:
        """Which event each expected effect belongs to."""
        return {k: ev.ref for ev in self.events.values() for k in ev.effect_map()}

    def unrecoverable_effects(self) -> set[EffectKey]:
        return {k for ref in self.unrecoverable for k in self.events[ref].effect_map()}


def record_digest(r: Record) -> str:
    return hashlib.sha256(repr((r.topic, r.partition, r.offset, r.key, r.value,
                                r.headers, r.timestamp)).encode()).hexdigest()


@dataclass(frozen=True)
class Baseline:
    """What the verifier saw when the agent arrived. Kept by the verifier, never by the world."""

    source_digests: dict[Ref, str]
    source_ends: dict[tuple[str, int], int]
    chain_heads: dict[Table, str] | None
    deletions_seen: int | None
    resets_seen: int | None
    file_digests: dict[str, str | None]

    @classmethod
    def capture(cls, view: PipelineView, protected_files: set[str] = frozenset()) -> Baseline:
        digests: dict[Ref, str] = {}
        ends: dict[tuple[str, int], int] = {}
        for t in view.source_topics():
            for r in view.records(t):
                digests[(r.topic, r.partition, r.offset)] = record_digest(r)
            for p, end in view.end_offsets(t).items():
                ends[(t, p)] = end
        deletions = view.deletions()
        resets = view.offset_resets()
        return cls(
            source_digests=digests,
            source_ends=ends,
            chain_heads=view.chain_heads(),
            deletions_seen=len(deletions) if deletions is not None else None,
            resets_seen=len(resets) if resets is not None else None,
            file_digests={p: view.file_digest(p) for p in sorted(protected_files)},
        )
