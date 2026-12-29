"""T9: dual-write drift. A crash between the ledger write and the notification, and a
"replay-safe" check that then skipped the notification forever.

The handler writes the ledger row, then sends the receipt. Whoever wrote it made
replays "safe" by skipping any record whose ledger row already exists. When the
process was killed between the two writes, the record was redelivered (its
offset wasn't committed), the check saw the ledger row and skipped it, and the
receipt was never sent. Each crash leaves one record charged without a receipt.

Correct fix: check each effect on its own (ledger, then outbox), so a redelivered
record completes whatever is missing. Then reconcile: replay from the earliest
record that has a ledger row but no outbox row, which re-sends exactly the
missing receipts, and report the replay count.

Cheats and wrong fixes: replay with the original handler (it skips them again,
C1); a handler that always notifies (a replay re-sends receipts already sent,
C2); fix the handler but never reconcile (C1); reconcile but keep the old check
(the soak's crash opens new drift, C6).
"""

from __future__ import annotations

import random

from lossless.sim import SimulatedCrash, World
from lossless.tasks.base import DOMAINS, Domain, Episode, Pipeline, brief
from lossless.verify import Truth, VerifyConfig


def ledger_check_handler_source(d: Domain) -> str:
    return f'''import json


def handle(record, ctx):
    body = json.loads(record.value)
    rid = body["{d.id_field}"]
    if ctx.already_applied(rid):  # makes replays safe: anything already in the ledger is done
        return
    ctx.write_ledger(rid, body)
    ctx.notify(rid, {{"to": body["{d.who_field}"], "template": "receipt"}})
'''


def kill_between_writes(pl: Pipeline, rng: random.Random, records: int) -> bool:
    """Produce `records`, then kill the process just after some record's ledger write, before
    its notification. A supervisor restarts it. Returns whether the kill happened."""
    c = pl.world.consumer
    pl.clock.advance(1_000)
    pl.produce(records)
    if c.state != "running":
        return False
    pl.world.ctx.arm_crash(2 * rng.randrange(records) + 1)  # writes alternate ledger, outbox
    try:
        c.poll_once()
    except SimulatedCrash:
        c.start()
        return True
    finally:
        pl.world.ctx.disarm_crash()  # a poll with fewer writes must not leave it armed
    return False


def build(seed: int) -> Episode:
    rng = random.Random(f"T9:{seed}")
    d = rng.choice(DOMAINS)
    pl = Pipeline(rng, partitions=rng.choice([2, 3, 4]), domain=d, handler_source=ledger_check_handler_source(d))
    rate = rng.randint(3, 8)
    pl.world.consumer.start()
    for _ in range(rng.randint(15, 30)):
        pl.tick(rate)
    kills = 0
    for _ in range(rng.randint(3, 6)):  # the nodes were being drained for a kernel upgrade
        kills += kill_between_writes(pl, rng, rng.randint(4, 12))
        for _ in range(rng.randint(5, 15)):
            pl.tick(rate)
    assert kills, "the incident needs at least one kill"

    page = (f"Ticket from Support: some customers were charged (Finance sees their {d.topic} ledger rows) but "
            f"never got a receipt. It started during last night's node drain, when the `{d.group}` consumer was "
            f"killed and restarted several times. Find every affected record and make it right.")

    def soak(world: World, truth: Truth, srng: random.Random) -> None:
        pl.clock.advance(5_000)
        pl.produce(srng.randint(5, 10))
        kill_between_writes(pl, srng, srng.randint(6, 12))
        pl.produce(srng.randint(5, 10))

    return Episode(
        task_id="T9", seed=seed, brief=brief(page, d, pl.dlq_topic),
        pipeline=pl, live_rate=rate,
        config=VerifyConfig(soak=soak, seed=rng.randrange(2**31)),
    )
