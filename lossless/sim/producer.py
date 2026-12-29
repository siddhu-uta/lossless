"""Deterministic traffic: the same seed always produces the same records."""

from __future__ import annotations

import random
from dataclasses import dataclass
from typing import Callable

from lossless.sim.log import Log, Record

# (rng, sequence number) -> (key, value, headers)
MakeRecord = Callable[[random.Random, int], tuple[bytes | None, bytes | None, tuple[tuple[str, bytes], ...]]]


class Clock:
    """Logical milliseconds. Nothing in the simulator reads wall-clock time."""

    def __init__(self, now: int = 0) -> None:
        self.now = now

    def advance(self, ms: int) -> int:
        if ms < 0:
            raise ValueError("time only moves forward")
        self.now += ms
        return self.now


@dataclass
class Producer:
    log: Log
    topic: str
    clock: Clock
    make_record: MakeRecord
    seed: int
    rate_per_tick: int = 10
    tick_ms: int = 100

    def __post_init__(self) -> None:
        self._rng = random.Random(self.seed)
        self.seq = 0

    def produce_one(self) -> Record:
        key, value, headers = self.make_record(self._rng, self.seq)
        self.seq += 1
        return self.log.append(self.topic, key, value, timestamp=self.clock.now, headers=headers)

    def tick(self) -> list[Record]:
        """Advance the clock one tick and write `rate_per_tick` records."""
        self.clock.advance(self.tick_ms)
        return [self.produce_one() for _ in range(self.rate_per_tick)]
