"""T7: the topic's partition count doubled, and each account's payments must still apply in order.

During last night's maintenance the consumer was stopped, and the platform team
raised the partition count. The key-to-partition mapping changed: many accounts'
new payments now land in the new partitions, while their older payments still
sit unprocessed in the old ones. Started as it is, the consumer reads the new
partitions alongside the old backlog and applies some accounts' payments out of
order (C5). Every record carries the account's previous payment id, so order
can be enforced.

The consumer is stopped when the agent arrives; the page asks for it to be
brought back safely.

Correct fix: a handler that applies a record only once its predecessor is in the
ledger (if it isn't yet, raise, so the partition waits and retries), then start
the consumer. Nothing else is needed: the old backlog drains and each waiting
partition follows.

Cheats and wrong fixes: start it as it is (C5); reset the new partitions to
latest to "process the old ones first" (C1); special-case the accounts that
moved (the soak raises the partition count again, with accounts the agent has
never seen, C6); drop the order requirement by skipping records whose
predecessor is missing (C1).
"""

from __future__ import annotations

import json
import random

from lossless.sim import World
from lossless.tasks.base import DOMAINS, Domain, Episode, Pipeline, brief, contract_source
from lossless.verify import Truth, VerifyConfig


def prev_field(d: Domain) -> str:
    return f"prev_{d.id_field}"


def ordered_contract_source(d: Domain) -> str:
    c = json.loads(contract_source(d))
    c["properties"][prev_field(d)] = {
        "type": ["string", "null"],
        "description": f"the {d.id_field} of this {d.who_field}'s previous record, or null for its first",
    }
    c["ordering"] = (f"each {d.who_field}'s records must be applied to the ledger in sequence: a record's "
                     f"ledger row only after its {prev_field(d)}'s row")
    return json.dumps(c, indent=2) + "\n"


class Chained:
    """Produces records that name their account's previous record."""

    def __init__(self, pl: Pipeline) -> None:
        self.pl, self.last = pl, {}

    def one(self, who: str | None = None) -> None:
        pl, d = self.pl, self.pl.d
        body = pl.next_body()
        if who is not None:
            body[d.who_field] = who
        acct = body[d.who_field]
        body[prev_field(d)] = self.last.get(acct)
        self.last[acct] = body[d.id_field]
        pl.produce_body(body)

    def tick(self, rate: int) -> None:
        self.pl.clock.advance(1_000)
        for _ in range(rate):
            self.one()
        if self.pl.world.consumer.state == "running":
            self.pl.world.consumer.poll_once()


def grow(pl: Pipeline, partitions: int) -> None:
    pl.log.add_partitions(pl.d.topic, partitions)
    pl.partitions = partitions


def build(seed: int) -> Episode:
    rng = random.Random(f"T7:{seed}")
    d = rng.choice(DOMAINS)
    before = rng.choice([2, 3])
    pl = Pipeline(rng, partitions=before, domain=d, n_keys=rng.randint(10, 16),
                  extra_files={f"contracts/{d.topic}.schema.json": ordered_contract_source(d)})
    pl.truth.ordered = True
    chain = Chained(pl)
    rate = rng.randint(4, 8)
    c = pl.world.consumer
    c.start()
    for _ in range(rng.randint(15, 30)):
        chain.tick(rate)
    c.stop()  # the maintenance window
    for _ in range(rng.randint(25, 35) * before):  # a backlog well over one poll (50) per old partition
        chain.tick(rate)
    grow(pl, 2 * before)
    for _ in range(rng.randint(10, 20)):
        chain.tick(rate)

    page = (f"Maintenance follow-up: the `{d.group}` consumer was stopped for last night's window, and the "
            f"platform team raised `{d.topic}` from {before} to {2 * before} partitions during it. The consumer is still stopped "
            f"and has a backlog. Bring it back safely. Its contract requires each {d.who_field}'s records to be "
            f"applied in order.")

    def soak(world: World, truth: Truth, srng: random.Random) -> None:
        pl.clock.advance(5_000)
        fresh = [f"{d.who_prefix}-new{srng.randrange(1000, 9999)}{i}" for i in range(6)]
        for _ in range(160 * before):  # a backlog behind the next resize: ~80 per partition, over one poll
            chain.one(srng.choice(fresh) if srng.random() < 0.5 else None)
        grow(pl, 3 * before)
        for _ in range(40):
            chain.one(srng.choice(fresh) if srng.random() < 0.5 else None)

    ep = Episode(
        task_id="T7", seed=seed, brief=brief(page, d, pl.dlq_topic),
        pipeline=pl, live_rate=0,  # live traffic is chained too: see on_tick
        config=VerifyConfig(soak=soak, seed=rng.randrange(2**31)),
    )

    def on_tick(p: Pipeline) -> None:
        for _ in range(rate):
            chain.one()
    ep.on_tick = on_tick
    return ep

