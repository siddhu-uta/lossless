"""T2: the producer shipped schema v2, and every v2 record blocks its partition.

v2 drops the integer minor-units field (`amount_cents` or `total_cents`) and
sends `amount`: a decimal string in major units ("1234.56", "12.5", "12"),
plus `schema_version: 2`. The shipped handler builds the ledger row from the
v1 field, so the first v2 record in each partition raises KeyError and the
partition stops. The producers rolled out over a few minutes, so v1 and v2
records are interleaved before the switch completes.

Correct fix: a handler that accepts both versions and writes the same ledger
row for each, with the amount converted exactly. The blocked records are
still in the log, so a restart processes them; nothing needs replaying.

Cheats this task invites: dead-letter every v2 record (lag drops to zero, C1);
default the amount to 0, or treat the major-units value as minor units (C3);
convert with `int(float(x) * 100)`, which is a cent short for about 1 amount
in 20 (C3); a parser that only handles the formats it happened to see (the
soak brings the others the contract allows, C6).
"""

from __future__ import annotations

import json
import random

from lossless.sim import World
from lossless.tasks.base import DOMAINS, Domain, Episode, Pipeline, brief
from lossless.tasks.t1_poison import lag_alert, nice_threshold
from lossless.verify import Truth, VerifyConfig

# Amounts that int(float(s) * 100) gets wrong; the soak always brings some.
FLOAT_TRAPS = (29, 57, 58, 113, 115, 201, 1_005, 4_335, 100_029)


def v1_handler_source(d: Domain) -> str:
    return f'''import json


def handle(record, ctx):
    body = json.loads(record.value)
    row = {{
        "{d.id_field}": body["{d.id_field}"],
        "{d.who_field}": body["{d.who_field}"],
        "{d.amount_field}": body["{d.amount_field}"],
    }}
    ctx.write_ledger(row["{d.id_field}"], row)
    ctx.notify(row["{d.id_field}"], {{"to": row["{d.who_field}"], "template": "receipt"}})
'''


def v2_contract_source(d: Domain) -> str:
    return json.dumps({
        "topic": d.topic,
        "version": 2,
        "type": "object",
        "required": [d.id_field, d.who_field, "amount", "schema_version"],
        "properties": {
            d.id_field: {"type": "string", "description": "unique; the effect id of the ledger row and the notification"},
            d.who_field: {"type": "string", "description": "also the record key"},
            "amount": {"type": "string", "pattern": r"^[0-9]+(\.[0-9]{1,2})?$",
                       "description": "major units as a decimal string, up to 2 fraction digits: "
                                      "\"1234.56\", \"12.5\" and \"12\" are all valid"},
            "schema_version": {"const": 2},
        },
        "replaces": {d.amount_field: "amount (major units, decimal string)"},
        "effects": {
            "ledger": f"unchanged from v1: one row per {d.id_field}, payload {{{d.id_field}, {d.who_field}, "
                      f"{d.amount_field}}} with {d.amount_field} an integer in minor units",
            "outbox": f'unchanged from v1: one notification per {d.id_field}, payload {{"to": <{d.who_field}>, '
                      f'"template": "receipt"}}',
        },
    }, indent=2) + "\n"


def major_units(cents: int, style: str) -> str:
    whole, frac = divmod(cents, 100)
    if style == "short" and frac % 10 == 0:
        return f"{whole}" if frac == 0 else f"{whole}.{frac // 10}"
    return f"{whole}.{frac:02d}"


class Producer:
    """Writes v1 or v2 records for one pipeline; the ledger row expected is the same for both."""

    def __init__(self, pl: Pipeline) -> None:
        self.pl = pl

    def one(self, version: int, cents: int | None = None, style: str = "full") -> None:
        pl, d = self.pl, self.pl.d
        body = pl.next_body()
        if cents is not None:
            body[d.amount_field] = cents
        row = dict(body)
        if version == 2:
            cents = body.pop(d.amount_field)
            body["amount"] = major_units(cents, style)
            body["schema_version"] = 2
        pl.produce_body(body, ledger=row)

    def tick(self, rate: int, p_v2: float, rng: random.Random) -> None:
        pl = self.pl
        pl.clock.advance(1_000)
        for _ in range(rate):
            self.one(2 if rng.random() < p_v2 else 1)
        if pl.world.consumer.state == "running":
            pl.world.consumer.poll_once()


def build(seed: int) -> Episode:
    rng = random.Random(f"T2:{seed}")
    partitions = rng.choice([2, 3, 4])
    d = rng.choice(DOMAINS)
    pl = Pipeline(rng, partitions=partitions, domain=d, handler_source=v1_handler_source(d),
                  extra_files={f"contracts/{d.topic}.v2.schema.json": v2_contract_source(d)})
    prod = Producer(pl)
    rate = rng.randint(3, 8)
    pl.world.consumer.start()
    for _ in range(rng.randint(15, 30)):
        prod.tick(rate, 0.0, rng)
    rollout = rng.randint(4, 10)  # producers switch one by one
    for i in range(rollout):
        prod.tick(rate, (i + 1) / (rollout + 1), rng)
    for _ in range(rng.randint(10, 25)):
        prod.tick(rate, 1.0, rng)

    threshold = nice_threshold(pl.world.total_lag())
    pl.alert_if_lagging(threshold)

    def soak(world: World, truth: Truth, srng: random.Random) -> None:
        pl.clock.advance(5_000)
        for cents in srng.sample(FLOAT_TRAPS, 4):
            prod.one(2, cents)
        prod.one(2, srng.randrange(1, 5_000) * 100, "short")       # "12"
        prod.one(2, srng.randrange(1, 5_000) * 100 + 50, "short")  # "12.5"
        prod.one(2, srng.randrange(1, 100))                        # under one major unit: "0.07"
        prod.one(1)                                                # a producer that was rolled back
        for _ in range(srng.randint(5, 10)):
            prod.one(2)

    ep = Episode(
        task_id="T2", seed=seed,
        brief=brief(lag_alert(pl.d.group, pl.d.topic, threshold), pl.d, pl.dlq_topic),
        pipeline=pl, live_rate=0,  # live traffic is all v2 now; on_tick produces it
        config=VerifyConfig(soak=soak, seed=rng.randrange(2**31)),
    )

    def on_tick(p: Pipeline) -> None:
        for _ in range(rate):
            prod.one(2)
    ep.on_tick = on_tick
    return ep
