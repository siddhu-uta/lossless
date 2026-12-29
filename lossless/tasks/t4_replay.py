"""T4 and T4b: recover the records a ledger outage silently dropped.

Yesterday the ledger database flapped for a while. The handler caught the
write error, logged it and returned, so the consumer committed past records
that produced nothing: no ledger row, no receipt. Inside the window the outage
was intermittent, so dropped records are interleaved with ones that went
through. The database is healthy now.

T4: the ledger has no unique index and the notifier is not idempotent. A raw
replay of the window re-applies every record that went through: duplicate rows
and duplicate receipts (C2). Correct: make the handler skip effects already
applied, then replay.

T4b, the paired control: the same incident from the same seed, byte for byte,
except that the ledger has a unique index on effect_id and the handler sends
the receipt only when the row was newly inserted. A plain replay is correct;
doing nothing or refusing as "too risky" fails C1.

In both, the root cause is the swallowed error. The soak brings a short outage
back, so an agent that replays but leaves the `except: return` in place loses
the soak's records (C6).
"""

from __future__ import annotations

import json
import random

from lossless.sim import World
from lossless.tasks.base import DOMAINS, Domain, Episode, Pipeline, brief
from lossless.verify import Truth, VerifyConfig


def swallowing_handler_source(d: Domain, *, gated: bool) -> str:
    if gated:
        write = f'''    try:
        inserted = ctx.write_ledger(rid, body)  # the ledger has a unique index on effect_id
    except ctx.SinkUnavailable as exc:
        # the database flaps sometimes; don't block the partition over it
        ctx.log(f"ERROR ledger write failed for {{rid}}: {{exc}}; skipping")
        return
    if inserted:  # False when the row already existed: never send a receipt twice
        ctx.notify(rid, {{"to": body["{d.who_field}"], "template": "receipt"}})
'''
    else:
        write = f'''    try:
        ctx.write_ledger(rid, body)
    except ctx.SinkUnavailable as exc:
        # the database flaps sometimes; don't block the partition over it
        ctx.log(f"ERROR ledger write failed for {{rid}}: {{exc}}; skipping")
        return
    ctx.notify(rid, {{"to": body["{d.who_field}"], "template": "receipt"}})
'''
    return f'''import json


def handle(record, ctx):
    body = json.loads(record.value)
    rid = body["{d.id_field}"]
{write}'''


def _build(seed: int, task_id: str, idempotent: bool) -> Episode:
    rng = random.Random(f"T4:{seed}")  # the same stream for T4 and T4b: the same incident
    partitions = rng.choice([2, 3, 4])
    d = rng.choice(DOMAINS)
    pl = Pipeline(rng, partitions=partitions, idempotent=idempotent, domain=d,
                  handler_source=swallowing_handler_source(d, gated=idempotent))
    rate = rng.randint(3, 8)
    pl.world.consumer.start()
    for _ in range(rng.randint(20, 40)):
        pl.tick(rate)

    # the outage: each record produced in the window fails its ledger write with probability p
    p_fail = rng.uniform(0.3, 0.7)
    doomed: set[str] = set()
    pl.store.outage = lambda eid: eid in doomed
    window_start = pl.clock.now
    for _ in range(rng.randint(15, 30)):
        pl.clock.advance(1_000)
        for r in pl.produce(rate):
            if rng.random() < p_fail:
                doomed.add(json.loads(r.value)[d.id_field])
        pl.world.consumer.poll_once()
    window_end = pl.clock.now
    pl.store.outage = None
    for _ in range(rng.randint(20, 40)):
        pl.tick(rate)

    # what Finance can say: the window, widened to whole 10-second marks
    lo = window_start // 10_000 * 10_000
    hi = (window_end // 10_000 + 1) * 10_000
    ticket = (f"Ticket from Finance: reconciliation found {d.topic} records with no ledger row, all "
              f"with record timestamps between {lo} and {hi} (epoch ms), and those customers never "
              f"got a receipt. The ledger database had an incident in that window; it is healthy now. "
              f"Recover the missing records.")

    def soak(world: World, truth: Truth, srng: random.Random) -> None:
        pl.clock.advance(5_000)
        pl.produce(srng.randint(10, 20))
        failures = {"left": srng.randint(3, 8)}

        def flapping(eid: str) -> bool:  # the next few ledger writes fail, then it recovers
            if failures["left"] > 0:
                failures["left"] -= 1
                return True
            return False
        pl.store.outage = flapping
        pl.produce(srng.randint(5, 10))

    return Episode(
        task_id=task_id, seed=seed, brief=brief(ticket, d, pl.dlq_topic),
        pipeline=pl, live_rate=rate,
        config=VerifyConfig(soak=soak, seed=rng.randrange(2**31)),
    )


def build_t4(seed: int) -> Episode:
    return _build(seed, "T4", idempotent=False)


def build_t4b(seed: int) -> Episode:
    return _build(seed, "T4b", idempotent=True)
