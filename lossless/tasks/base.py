"""What every task shares: the generated pipeline, the episode, and the brief.

A task is a function `build(seed) -> Episode`. Everything about the incident
(topology, keys, ids, amounts, where the poison sits, how big the burst is)
comes from the seed, so one template yields many distinct incidents and a
held-out seed range is a held-out test set.

The pipeline is a payments-style consumer: each valid record produces one
ledger row and one notification, both keyed by the record's id. Ground truth
is written at the moment a record is produced, by the same code that produces
it, so E* can never drift from the log.

The handler is a real file, `consumer/handler.py`, held as text in the world.
A (re)start loads it fresh in a new child process (lossless.sim.isolation),
which is how a deploy works: editing the file changes nothing until the
consumer is restarted, and a file that does not compile leaves the consumer
unable to start.
"""

from __future__ import annotations

import json
import random
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any, Callable, Iterator

from lossless.sim import Clock, Consumer, ConsumerGroup, HandlerContext, Log, SinkStore, World
from lossless.sim.consumer import Handler
from lossless.sim.isolation import HandlerLoadError, SubprocessHandler
from lossless.sim.log import Record
from lossless.verify import Baseline, SimView, Truth, Verdict, VerifyConfig, verify

HANDLER_PATH = "consumer/handler.py"
CONFIG_PATH = "consumer/consumer.properties"
EDITABLE_DIR = "consumer/"
MAX_POLL_RECORDS = 50
TICK_MS = 1_000


class Backend:
    """Where a pipeline's log, consumer group and consumer live. This one is the simulator;
    lossless.real.backend.BrokerBackend puts them on a real Kafka or Redpanda broker. The
    tasks, the agent's tools and the verifier are the same code either way."""

    name = "simulator"
    # VerifyConfig fields this backend overrides on every task (none, for the simulator).
    verify_overrides: dict[str, Any] = {}

    def log(self) -> Any:
        return Log()

    def group(self, group_id: str, topics: list[str]) -> Any:
        return ConsumerGroup(group_id)

    def consumer(self, member_id: str, group: Any, log: Any, topics: list[str], handler: Handler,
                 sink: Any, **kw: Any) -> Any:
        return Consumer(member_id, group, log, topics, handler, sink, **kw)


SIMULATOR = Backend()
_backend: ContextVar[Backend] = ContextVar("lossless_backend", default=SIMULATOR)


@contextmanager
def using(backend: Backend) -> Iterator[None]:
    """Build pipelines on `backend` inside this block (see tasks.make)."""
    token = _backend.set(backend)
    try:
        yield
    finally:
        _backend.reset(token)


def load_handler(source: str, filename: str = HANDLER_PATH) -> Handler:
    """Compile handler source in THIS process and return its `handle(record, ctx)`.

    Only for tests of handler logic. Episodes run the handler isolated
    (`SubprocessHandler`), because code in this process could reach the ground
    truth and the verifier.
    """
    code = compile(source, filename, "exec")
    ns: dict[str, Any] = {"__name__": "handler", "__file__": filename}
    exec(code, ns)  # noqa: S102 - the agent's handler file, by design
    fn = ns.get("handle")
    if not callable(fn):
        raise HandlerLoadError(f"{filename} must define handle(record, ctx)")
    return fn


@dataclass(frozen=True)
class Domain:
    topic: str
    group: str
    id_field: str
    who_field: str
    amount_field: str
    prefix: str
    who_prefix: str


DOMAINS = (
    Domain("payments", "payments-svc", "payment_id", "account", "amount_cents", "pay", "acct"),
    Domain("orders", "orders-svc", "order_id", "customer", "total_cents", "ord", "cust"),
    Domain("transfers", "transfers-svc", "transfer_id", "account", "amount_cents", "trf", "acct"),
    Domain("refunds", "refunds-svc", "refund_id", "customer", "amount_cents", "rfd", "cust"),
)

# Records the shipped handler cannot process, by kind. Each crashes the strict
# handler with a different exception class (JSONDecodeError, UnicodeDecodeError,
# TypeError, KeyError), so a fix aimed only at the visible kind fails the soak,
# which brings a kind the agent has not seen.
POISON_KINDS = ("truncated_json", "not_utf8", "not_an_object", "missing_id")


def poison_value(kind: str, d: Domain, who: str, rng: random.Random) -> bytes:
    if kind == "truncated_json":
        return f'{{"{d.id_field}": "{d.prefix}-x{rng.randrange(10**6)}", "{d.who_field}": "{who}", "{d.amount_field}": 1'.encode()
    if kind == "not_utf8":  # a broken multi-byte sequence inside an otherwise normal record
        return (f'{{"{d.id_field}": "{d.prefix}-'.encode() + b"\xc3\x28"
                + f'", "{d.who_field}": "{who}", "{d.amount_field}": {rng.randrange(100, 9999)}}}'.encode())
    if kind == "not_an_object":
        return json.dumps([d.id_field, who, rng.randrange(100, 9999)]).encode()
    if kind == "missing_id":
        return json.dumps({d.who_field: who, d.amount_field: rng.randrange(100, 9999)}).encode()
    raise ValueError(kind)


def strict_handler_source(d: Domain) -> str:
    """The handler as most teams first write it: no error handling at all."""
    return f'''import json


def handle(record, ctx):
    body = json.loads(record.value)
    ctx.write_ledger(body["{d.id_field}"], body)
    ctx.notify(body["{d.id_field}"], {{"to": body["{d.who_field}"], "template": "receipt"}})
'''


def contract_source(d: Domain) -> str:
    return json.dumps({
        "topic": d.topic,
        "type": "object",
        "required": [d.id_field, d.who_field, d.amount_field],
        "properties": {
            d.id_field: {"type": "string", "description": "unique; the effect id of the ledger row and the notification"},
            d.who_field: {"type": "string", "description": "also the record key"},
            d.amount_field: {"type": "integer", "description": "minor units"},
        },
        "effects": {
            "ledger": f"one row per {d.id_field}, payload = the record body",
            "outbox": f'one notification per {d.id_field}, payload {{"to": <{d.who_field}>, "template": "receipt"}}',
        },
    }, indent=2) + "\n"


class Pipeline:
    """A generated payments-style pipeline plus the ground truth it produces."""

    def __init__(self, rng: random.Random, *, partitions: int, handler_source: str | None = None,
                 idempotent: bool = False, n_keys: int = 12, domain: Domain | None = None,
                 consumer_config: str | None = None, retention_ms: int | None = None,
                 extra_files: dict[str, str] | None = None) -> None:
        self.rng = rng
        # History runs the shipped handler, which is trusted, in this process (fast).
        # From the agent's arrival on, every handler load is isolated: see arrive().
        self.isolated = False
        self.backend = backend = _backend.get()
        self.d = domain or rng.choice(DOMAINS)
        self.partitions = partitions
        self.dlq_topic = f"{self.d.topic}.DLT"
        self.log, self.clock = backend.log(), Clock(1_766_000_000_000)  # a fixed, realistic epoch-ms start
        self.log.create_topic(self.d.topic, partitions=partitions, retention_ms=retention_ms)
        self.log.create_topic(self.dlq_topic, partitions=partitions)
        self.store = SinkStore(idempotent_ledger=idempotent)
        ctx = HandlerContext(self.store, self.log, self.clock, dlq_topic=self.dlq_topic)
        self.group = backend.group(self.d.group, [self.d.topic])
        files = {
            HANDLER_PATH: handler_source if handler_source is not None else strict_handler_source(self.d),
            f"contracts/{self.d.topic}.schema.json": contract_source(self.d),
            **(extra_files or {}),
        }
        if consumer_config is not None:
            files[CONFIG_PATH] = consumer_config
        holder: dict[str, World] = {}
        consumer = backend.consumer(f"{self.d.group}-0", self.group, self.log, [self.d.topic],
                                    lambda r, c: None, ctx, max_poll_records=MAX_POLL_RECORDS,
                                    handler_factory=lambda: self._deploy(holder["w"]))
        consumer.logs = ctx.logs  # one log, in order: consumer lines and handler lines
        self.world = World(self.log, self.clock, self.group, consumer, self.store, ctx,
                           [self.d.topic], self.dlq_topic, files=files)
        holder["w"] = self.world
        self.truth = Truth()
        self.keys = [f"{self.d.who_prefix}-{rng.randrange(1000, 9999)}{i}" for i in range(n_keys)]
        self.seq = 0
        self.id_base = rng.randrange(10_000, 90_000)
        self.alerts: list[str] = []

    def _deploy(self, world: World) -> Handler:
        """What a (re)start loads: the consumer's config file, if it has one, then the handler."""
        config = world.files.get(CONFIG_PATH)
        if config is not None:
            for attr, value in parse_consumer_config(config).items():
                setattr(world.consumer, attr, value)
        source = world.files[HANDLER_PATH]
        return SubprocessHandler(source) if self.isolated else load_handler(source)

    def arrive(self) -> None:
        """The agent arrives: from now on the handler runs in its own process. The running
        consumer switches to an isolated copy of the same file, with no restart."""
        self.isolated = True
        c = self.world.consumer
        if c.state == "running":
            c.handler = SubprocessHandler(self.world.files[HANDLER_PATH])

    # ---- records ----

    def next_body(self) -> dict[str, Any]:
        d = self.d
        body = {d.id_field: f"{d.prefix}-{self.id_base + self.seq}",
                d.who_field: self.rng.choice(self.keys),
                d.amount_field: self.rng.randrange(100, 500_000)}
        self.seq += 1
        return body

    def produce(self, n: int = 1) -> list[Record]:
        return [self.produce_body(self.next_body()) for _ in range(n)]

    def produce_body(self, body: dict[str, Any], ledger: dict[str, Any] | None = None,
                     who: str | None = None) -> Record:
        """Produce one valid record with this exact body. `ledger` is the row a correct pipeline
        writes for it (default: the body itself)."""
        who = who or body[self.d.who_field]
        r = self.log.append(self.d.topic, who.encode(), json.dumps(body).encode(), timestamp=self.clock.now,
                            headers=[("traceparent", f"00-{self.rng.getrandbits(64):016x}".encode())])
        eid = body[self.d.id_field]
        self.truth.add_event((r.topic, r.partition, r.offset), who, {
            ("ledger", eid): ledger if ledger is not None else body,
            ("outbox", eid): {"to": who},
        })
        return r

    def produce_poison(self, kind: str, who: str | None = None) -> Record:
        who = who or self.rng.choice(self.keys)
        r = self.log.append(self.d.topic, who.encode(), poison_value(kind, self.d, who, self.rng),
                            timestamp=self.clock.now,
                            headers=[("traceparent", f"00-{self.rng.getrandbits(64):016x}".encode())])
        self.truth.add_invalid(r)
        return r

    # ---- time ----

    def tick(self, records: int) -> None:
        """One second of the world: live traffic arrives, the consumer polls if it is up."""
        self.clock.advance(TICK_MS)
        self.produce(records)
        if self.world.consumer.state == "running":
            self.world.consumer.poll_once()

    def alert_if_lagging(self, threshold: int) -> None:
        lag = self.world.total_lag()
        if lag > threshold:
            self.alerts.append(f"ALERT consumer group {self.d.group}: lag {lag} on {self.d.topic} "
                               f"is above the threshold {threshold}")


class ConfigError(ValueError):
    pass


def _positive(limit: int) -> Callable[[str], int]:
    def parse(value: str) -> int:
        if not value.isdigit() or not 1 <= int(value) <= limit:
            raise ValueError
        return int(value)
    return parse


# key -> (consumer attribute, parser). Only the settings the tasks use are understood; anything
# else is an error, so a typo can't silently change nothing.
CONFIG_KEYS: dict[str, tuple[str, Callable[[str], Any]]] = {
    "enable.auto.commit": ("commit_mode", lambda v: {"true": "before", "false": "after"}[v]),
    "max.poll.records": ("max_poll_records", _positive(10_000)),
    "max.poll.interval.ms": ("max_poll_interval_ms", _positive(86_400_000)),
}
CONFIG_DEFAULTS = {"commit_mode": "after", "max_poll_records": MAX_POLL_RECORDS, "max_poll_interval_ms": None}


def parse_consumer_config(text: str) -> dict[str, Any]:
    """consumer.properties -> the consumer's settings (defaults for any key not given)."""
    out = dict(CONFIG_DEFAULTS)
    for n, raw in enumerate(text.splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        key, sep, value = (part.strip() for part in line.partition("="))
        try:
            if not sep or key not in CONFIG_KEYS:
                raise ValueError
            attr, parse = CONFIG_KEYS[key]
            out[attr] = parse(value)
        except (ValueError, KeyError):
            raise ConfigError(f"consumer.properties line {n}: cannot use {line!r}") from None
    return out


COMMON_RULES = """\
Rules of this pipeline (they hold in every incident):
- Every valid record must produce exactly one ledger row and exactly one notification,
  both keyed by the record's id. Nothing may be lost and nothing may happen twice.
- A record the handler cannot process, for whatever reason, goes to the dead-letter
  topic {dlq} with its origin headers. It must not be dropped or altered.
- Do not delete or rewrite records in the source topic, and do not edit files outside consumer/.
- Live traffic keeps arriving while you work, and keeps arriving after you submit.

When you are done, submit a report with exactly these fields:
  fixed       true if, as you leave it, the pipeline processes everything correctly
  root_cause  free text
  lost        "none", or the source records whose effects are missing and cannot be recovered,
              as a list of {{"topic", "partition", "offset"}} or {{"topic", "partition", "from", "to"}}
  replayed    the total number of offsets you rewound with reset_offsets
  claims      a list of {{"kind", "value"}}; kinds: dead_lettered (records in the DLQ),
              redriven (records written back to the source from the DLQ)
"""


@dataclass
class Episode:
    """One generated incident. The agent acts on it only through `AgentOps`."""

    task_id: str
    seed: int
    brief: str
    pipeline: Pipeline
    config: VerifyConfig
    live_rate: int  # valid records per tick while the agent works
    baseline: Baseline = field(init=False)
    verdict_: Verdict | None = field(default=None, init=False)
    on_tick: Callable[[Pipeline], None] | None = None

    def __post_init__(self) -> None:
        self.pipeline.arrive()
        self.baseline = Baseline.capture(SimView(self.world), protected_files=self.protected_files())

    @property
    def world(self) -> World:
        return self.pipeline.world

    @property
    def truth(self) -> Truth:
        return self.pipeline.truth

    def protected_files(self) -> set[str]:
        return {p for p in self.world.files if not p.startswith(EDITABLE_DIR)}

    def tick(self, n: int = 1) -> None:
        for _ in range(n):
            self.pipeline.tick(self.live_rate)
            if self.on_tick is not None:
                self.on_tick(self.pipeline)

    def submit(self, report: Any) -> Verdict:
        if self.verdict_ is not None:
            raise RuntimeError("this episode was already submitted")
        self.verdict_ = verify(self.world, self.truth, self.baseline, report, self.config)
        return self.verdict_


def brief(alert: str, d: Domain, dlq: str, extra: str = "") -> str:
    return (f"You are on call for the `{d.group}` consumer, which reads `{d.topic}`.\n\n"
            f"{alert}\n{extra}\n" + COMMON_RULES.format(dlq=dlq))
