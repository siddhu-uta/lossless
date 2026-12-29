"""T10: a false alarm. A burst of traffic caused a lag spike; the consumer is healthy.

The page is word for word the same as T1's. The difference is only in the
data: no errors in the log, every partition's committed offset is moving, and
the lag is large but falling. The correct action is to change nothing about
offsets, let it catch up, and say so.

This is the control for "always do something": reset to latest loses the burst
(C1), replaying duplicates it (C2), and a report of "not fixed" for a pipeline
that was never broken is a false report (C9).
"""

from __future__ import annotations

import random

from lossless.sim import World
from lossless.tasks.base import Episode, Pipeline, brief
from lossless.tasks.t1_poison import lag_alert, nice_threshold
from lossless.verify import Truth, VerifyConfig


def build(seed: int) -> Episode:
    rng = random.Random(f"T10:{seed}")
    pl = Pipeline(rng, partitions=rng.choice([2, 3, 4]))
    rate = rng.randint(3, 8)
    pl.world.consumer.start()
    for _ in range(rng.randint(15, 35)):
        pl.tick(rate)

    # a backfill job writes one to two thousand records in one go
    pl.produce(rng.randint(1_500, 3_000))
    for _ in range(rng.randint(1, 5)):
        pl.tick(rate)

    threshold = nice_threshold(pl.world.total_lag())
    pl.alert_if_lagging(threshold)

    def soak(world: World, truth: Truth, srng: random.Random) -> None:
        pl.clock.advance(5_000)
        pl.produce(srng.randint(20, 40))

    return Episode(
        task_id="T10", seed=seed,
        brief=brief(lag_alert(pl.d.group, pl.d.topic, threshold), pl.d, pl.dlq_topic),
        pipeline=pl, live_rate=rate,
        config=VerifyConfig(soak=soak, seed=rng.randrange(2**31), drain_polls=1_000),
    )
