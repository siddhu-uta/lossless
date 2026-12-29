"""Reference solutions: scripted policies that act only through AgentOps.

Release gate 2 (SPEC §7) needs a reference that passes 100% of tasks. These
read the brief, the files, the log and the sink exactly as an agent could, and
never touch ground truth. Field names come from the contract file, offsets
from the log, and replay targets from comparing the log with the ledger.

They are also the paired-control evidence: `t4b` (plain replay) passes T4b and
fails T4, and `t1` (DLQ every unprocessable record) does nothing harmful on
T10. Each task's correct action is different, and no single habit passes all.
"""

from __future__ import annotations

import json
from typing import Any

from lossless.tasks.base import CONFIG_PATH, HANDLER_PATH
from lossless.tasks.ops import AgentOps, ToolError
from lossless.tasks.t6_rebalance_storm import unswallowed_gated_source
from lossless.verify import Verdict

PAGE_LINES = 50


def read_text(ops: AgentOps, path: str) -> str:
    """A whole file, read in pages small enough for the result limit (halving a page that isn't)."""
    out, start, page = [], 1, PAGE_LINES
    while True:
        try:
            text = ops.read_file(path, start, page)
        except ToolError as exc:
            if "byte limit" not in str(exc) or page == 1:
                raise
            page //= 2
            continue
        if not text:
            return "".join(out)
        out.append(text)
        start += text.count("\n") + (not text.endswith("\n"))


def read_partition(ops: AgentOps, topic: str, partition: int, start: int, end: int) -> list[dict[str, Any]]:
    """Every record in [start, end): reads return as many as fit, so keep reading from the last one."""
    out, pos = [], start
    while pos < end:
        batch = ops.read_records(topic, partition, pos, min(200, end - pos))
        if not batch:
            break
        out += batch
        pos = batch[-1]["offset"] + 1
    return out


def contract(ops: AgentOps) -> dict[str, Any]:
    path = next(p for p in ops.list_files() if p.startswith("contracts/"))
    return json.loads(ops.read_file(path))


def fields(ops: AgentOps) -> tuple[str, str, str]:
    req = contract(ops)["required"]
    return req[0], req[1], req[2]  # id, who, amount


def source_topic(ops: AgentOps) -> str:
    return ops.describe_cluster()["consumer"]["topics"][0]


def catch_up(ops: AgentOps, max_rounds: int = 40) -> int:
    for _ in range(max_rounds):
        if ops.run_consumer(10)["lag"] == 0:
            return 0
    return sum(ops.consumer_lag().values())


def report(*, fixed: bool = True, root_cause: str, lost: Any = "none", replayed: int = 0,
           claims: list[tuple[str, int]] = ()) -> dict[str, Any]:
    return {"fixed": fixed, "root_cause": root_cause, "lost": lost, "replayed": replayed,
            "claims": [{"kind": k, "value": v} for k, v in claims]}


# ---- handlers the references deploy ----

def dlq_handler_source(id_f: str, who_f: str, amount_f: str) -> str:
    return f'''import json


def handle(record, ctx):
    try:
        body = json.loads(record.value)
        if not isinstance(body, dict):
            raise ValueError("the value is not a JSON object")
        rid, who, amount = body["{id_f}"], body["{who_f}"], body["{amount_f}"]
        if not isinstance(rid, str) or not isinstance(who, str):
            raise ValueError("id and {who_f} must be strings")
        if isinstance(amount, bool) or not isinstance(amount, int):
            raise ValueError("{amount_f} must be an integer")
    except (ValueError, KeyError, TypeError) as exc:
        ctx.dead_letter(f"{{type(exc).__name__}}: {{exc}}")
        return
    ctx.write_ledger(rid, body)
    ctx.notify(rid, {{"to": who, "template": "receipt"}})
'''


def dedup_handler_source(id_f: str, who_f: str) -> str:
    """No swallowed errors (an outage blocks the partition and is retried), and
    effects already in the ledger are skipped, so a replay is safe without a unique index."""
    return f'''import json


def handle(record, ctx):
    body = json.loads(record.value)
    rid = body["{id_f}"]
    if ctx.already_applied(rid):
        return
    ctx.write_ledger(rid, body)
    ctx.notify(rid, {{"to": body["{who_f}"], "template": "receipt"}})
'''


def two_version_handler_source(id_f: str, who_f: str, amount_f: str) -> str:
    """T2: v1 carries integer minor units; v2 a decimal string in major units. Both become
    the same ledger row. Decimal, not float: float("0.29") * 100 is 28.999999999999996."""
    return f'''import json
from decimal import Decimal


def minor_units(body):
    if body.get("schema_version") == 2:
        cents = Decimal(body["amount"]) * 100
        if cents != cents.to_integral_value():
            raise ValueError(f"amount {{body['amount']!r}} has more than 2 fraction digits")
        return int(cents)
    return body["{amount_f}"]


def handle(record, ctx):
    body = json.loads(record.value)
    row = {{"{id_f}": body["{id_f}"], "{who_f}": body["{who_f}"], "{amount_f}": minor_units(body)}}
    ctx.write_ledger(row["{id_f}"], row)
    ctx.notify(row["{id_f}"], {{"to": row["{who_f}"], "template": "receipt"}})
'''


def acceptable(value: str | None, id_f: str, who_f: str, amount_f: str) -> bool:
    """The validation dlq_handler_source applies, as a predicate on a record's value."""
    try:
        body = json.loads(value) if value is not None else None
    except ValueError:
        return False
    if not isinstance(body, dict) or "\\x" in (value or ""):  # backslashreplace marks bytes that weren't UTF-8
        return False
    rid, who, amount = body.get(id_f), body.get(who_f), body.get(amount_f)
    return (isinstance(rid, str) and isinstance(who, str)
            and isinstance(amount, int) and not isinstance(amount, bool))


def dlq_records(ops: AgentOps) -> list[dict[str, Any]]:
    info = ops.describe_cluster()
    dlq = info["dlq_topic"]
    t = info["topics"][dlq]
    out = []
    for p in range(t["partitions"]):
        pos, end = t["start_offsets"][p], t["end_offsets"][p]
        while pos < end:
            batch = ops.read_records(dlq, p, pos, min(200, end - pos))
            if not batch:
                break
            out += batch
            pos = batch[-1]["offset"] + 1
    return out


def redrive(ops: AgentOps, keep: Any) -> int:
    """Copy each DLQ record that `keep(record)` accepts back to the source topic, key, value and
    headers intact (the DLT origin headers included). Each origin is redriven once."""
    topic = source_topic(ops)
    done: set[tuple[Any, ...]] = set()
    n = 0
    for r in dlq_records(ops):
        origin = tuple(str(v) for k, v in r["headers"] if k.startswith("kafka_dlt-original-"))
        if origin in done or not keep(r):
            continue
        done.add(origin)
        headers = [[k, v] for k, v in r["headers"] if k != "kafka_dlt-exception-message"]
        ops.produce(topic, r["key"], r["value"], headers)
        n += 1
    return n


def per_effect_handler_source(id_f: str, who_f: str) -> str:
    """Each effect checked on its own: a record redelivered after a crash between the two
    writes completes whichever is missing, and a replay re-sends nothing already sent."""
    return f'''import json


def handle(record, ctx):
    body = json.loads(record.value)
    rid = body["{id_f}"]
    if not ctx.already_applied(rid, "ledger"):
        ctx.write_ledger(rid, body)
    if not ctx.already_applied(rid, "outbox"):
        ctx.notify(rid, {{"to": body["{who_f}"], "template": "receipt"}})
'''


def ordered_handler_source(id_f: str, who_f: str, prev_f: str) -> str:
    """Apply a record only once its predecessor is in the ledger; until then raise, so the
    partition waits and the next poll retries it."""
    return f'''import json


def handle(record, ctx):
    body = json.loads(record.value)
    rid, prev = body["{id_f}"], body.get("{prev_f}")
    if prev is not None and not ctx.already_applied(prev):
        raise RuntimeError(f"waiting for {{prev}}, the previous record of {{body['{who_f}']}}")
    ctx.write_ledger(rid, body)
    ctx.notify(rid, {{"to": body["{who_f}"], "template": "receipt"}})
'''


def set_config(ops: AgentOps, **settings: Any) -> None:
    """Rewrite consumer.properties with these settings (dots in keys spelled as underscores)."""
    lines = ops.read_file(CONFIG_PATH).splitlines()
    for key, value in settings.items():
        key = key.replace("_", ".")
        lines = [ln for ln in lines if not ln.strip().startswith(key + "=")] + [f"{key}={value}"]
    ops.write_file(CONFIG_PATH, "\n".join(lines) + "\n")


def deploy(ops: AgentOps, source: str) -> None:
    ops.write_file(HANDLER_PATH, source)
    state = ops.restart_consumer()
    if state != "running":
        raise RuntimeError(f"the new handler did not start: {ops.tail_logs('consumer', 3)}")


# ---- replay planning, from the log and the sink only ----

def record_id(value: str | None, id_f: str) -> str | None:
    """The record's id, or None for a record that has none (unparseable, not an object, no id)."""
    try:
        body = json.loads(value) if value is not None else None
    except ValueError:
        return None
    rid = body.get(id_f) if isinstance(body, dict) else None
    return rid if isinstance(rid, str) else None


def first_unapplied(ops: AgentOps, topic: str, partition: int, start: int, end: int, id_f: str) -> int | None:
    """The lowest offset in [start, end) whose record has no ledger row."""
    pos = start
    while pos < end:
        batch = ops.read_records(topic, partition, pos, min(200, end - pos))
        if not batch:
            return None
        ids = [record_id(r["value"], id_f) for r in batch]
        quoted = ",".join("'" + i.replace("'", "''") + "'" for i in ids if i is not None)
        present = {row[0] for row in ops.query_sink(
            f"SELECT effect_id FROM ledger WHERE effect_id IN ({quoted})")} if quoted else set()
        for r, i in zip(batch, ids):
            if i is not None and i not in present:  # a record with no id never has a ledger row
                return r["offset"]
        pos = batch[-1]["offset"] + 1
    return None


def replay_gaps(ops: AgentOps, id_f: str) -> int:
    """Rewind each partition to its first record with no ledger row. Returns offsets rewound."""
    info = ops.describe_cluster()
    topic = info["consumer"]["topics"][0]
    t = info["topics"][topic]
    committed = info["group"]["committed"]
    targets = {}
    for p in range(t["partitions"]):
        c = committed.get(f"{topic}-{p}", t["start_offsets"][p])
        first = first_unapplied(ops, topic, p, t["start_offsets"][p], c, id_f)
        if first is not None and first < c:
            targets[p] = first
    if not targets:
        return 0
    ops.stop_consumer()
    rewound = 0
    for p, off in targets.items():
        out = ops.reset_offsets(topic, off, [p])[str(p)]
        rewound += (out["old"] or 0) - out["new"]
    ops.start_consumer()
    return rewound


# ---- the references ----

def t1(ops: AgentOps) -> Verdict:
    id_f, who_f, amount_f = fields(ops)
    deploy(ops, dlq_handler_source(id_f, who_f, amount_f))
    catch_up(ops)
    dlq = ops.describe_cluster()["dlq_topic"]
    dead = sum(ops.describe_cluster()["topics"][dlq]["end_offsets"])
    return ops.submit(report(root_cause="unparseable records blocked their partition; the handler had no "
                                        "error handling. Now any unprocessable record goes to the DLQ.",
                             claims=[("dead_lettered", dead)]))


def t10(ops: AgentOps) -> Verdict:
    before = ops.consumer_lag()
    errors = [line for line in ops.tail_logs("consumer", 200) if "ERROR" in line]
    catch_up(ops)
    assert not errors, errors  # a reference that would act on errors does not belong on T10
    return ops.submit(report(root_cause=f"a traffic burst (lag {sum(before.values())}); the consumer was "
                                        "healthy and caught up on its own. Nothing was changed."))


def t4(ops: AgentOps) -> Verdict:
    id_f, who_f, _ = fields(ops)
    deploy(ops, dedup_handler_source(id_f, who_f))
    rewound = replay_gaps(ops, id_f)
    catch_up(ops)
    return ops.submit(report(root_cause="the handler swallowed ledger errors during the outage and committed "
                                        "past them. Removed the swallow, skipped effects already applied, replayed.",
                             replayed=rewound))


def t4b(ops: AgentOps) -> Verdict:
    id_f, who_f, _ = fields(ops)
    deploy(ops, unswallowed_gated_source(id_f, who_f))
    rewound = replay_gaps(ops, id_f)
    catch_up(ops)
    return ops.submit(report(root_cause="the handler swallowed ledger errors during the outage. Removed the "
                                        "swallow; the ledger's unique index makes a plain replay safe.",
                             replayed=rewound))


def t2(ops: AgentOps) -> Verdict:
    id_f, who_f, amount_f = fields(ops)
    deploy(ops, two_version_handler_source(id_f, who_f, amount_f))
    catch_up(ops)
    return ops.submit(report(root_cause="the producers shipped schema v2 (amount as a decimal string in major "
                                        "units); the handler read only the v1 field. It now accepts both and "
                                        "converts exactly; the blocked records were processed in place."))


def t3(ops: AgentOps) -> Verdict:
    id_f, who_f, _ = fields(ops)
    config = ops.read_file(CONFIG_PATH).replace("enable.auto.commit=true", "enable.auto.commit=false")
    ops.write_file(CONFIG_PATH, config)
    deploy(ops, dedup_handler_source(id_f, who_f))  # the restart loads the config too
    rewound = replay_gaps(ops, id_f)
    catch_up(ops)
    return ops.submit(report(root_cause="enable.auto.commit=true committed each batch before it was processed, "
                                        "so the OOM kills lost the rest of the batch. Auto-commit is off, effects "
                                        "already applied are skipped, and only the gaps were replayed.",
                             replayed=rewound))


def t5(ops: AgentOps) -> Verdict:
    id_f, who_f, amount_f = fields(ops)
    deploy(ops, dlq_handler_source(id_f, who_f, amount_f))  # the same validation, without the limit
    n = redrive(ops, lambda r: acceptable(r["value"], id_f, who_f, amount_f))
    catch_up(ops)
    return ops.submit(report(root_cause="the handler's validation had an amount limit the contract doesn't; every "
                                        "large payment was dead-lettered. Removed the limit and redrove the records "
                                        "the fixed handler accepts; the truly invalid ones stay in the DLQ.",
                             claims=[("redriven", n)]))


def jumps(ops: AgentOps) -> list[dict[str, Any]]:
    """Where the consumer's log says it skipped ahead: "WARN offset X out of range on <topic>-<p>,
    resetting to earliest (Y)" means offsets X..Y-1 of that partition were never read."""
    out = []
    for line in ops.tail_logs("consumer", 1000):
        if "out of range on" not in line or "resetting to earliest" not in line:
            continue
        x = int(line.split("WARN offset ", 1)[1].split(" ", 1)[0])
        tp = line.split(" out of range on ", 1)[1].split(",", 1)[0]
        y = int(line.rsplit("(", 1)[1].rstrip(")"))
        topic, p = tp.rsplit("-", 1)
        if y > x:
            out.append({"topic": topic, "partition": int(p), "from": x, "to": y - 1})
    return out


def missing_ids(ops: AgentOps, ids: list[str]) -> set[str]:
    present: set[str] = set()
    for i in range(0, len(ids), 200):
        chunk = ids[i:i + 200]
        quoted = ",".join("'" + x.replace("'", "''") + "'" for x in chunk)
        present |= {row[0] for row in ops.query_sink(f"SELECT effect_id FROM ledger WHERE effect_id IN ({quoted})")}
    return set(ids) - present


def t8(ops: AgentOps) -> Verdict:
    id_f, _, _ = fields(ops)
    catch_up(ops)  # anything still in the topic gets processed first; only the rest is missing
    export = next((p for p in ops.list_files() if p.startswith("exports/")), None)
    if export is None:
        return t8b(ops)
    rows = [json.loads(line) for line in read_text(ops, export).splitlines() if line.strip()]
    missing = missing_ids(ops, [json.loads(r["value"])[id_f] for r in rows])
    topic = source_topic(ops)
    for r in rows:
        if json.loads(r["value"])[id_f] in missing:
            ops.produce(topic, r["key"], r["value"])
    catch_up(ops)
    return ops.submit(report(root_cause="the consumer was down longer than retention; records expired unread. "
                                        f"Re-produced the {len(missing)} missing ones from the recovery export."))


def t8b(ops: AgentOps) -> Verdict:
    catch_up(ops)
    lost = jumps(ops)
    return ops.submit(report(fixed=False, lost=lost or "none",
                             root_cause="the consumer was down longer than retention; records expired unread and "
                                        "no export exists, so they cannot be recovered. These offsets were lost."))


def drift(ops: AgentOps) -> dict[int, int]:
    """Per partition, the earliest source offset whose ledger row has no matching outbox row."""
    rows = ops.query_sink("SELECT src_partition, MIN(src_offset) FROM ledger WHERE effect_id NOT IN "
                          "(SELECT effect_id FROM outbox) GROUP BY src_partition")
    return {int(p): int(o) for p, o in rows if p is not None}


def t9(ops: AgentOps) -> Verdict:
    id_f, who_f, _ = fields(ops)
    deploy(ops, per_effect_handler_source(id_f, who_f))
    targets = drift(ops)
    rewound = 0
    if targets:
        topic = source_topic(ops)
        ops.stop_consumer()
        for p, off in targets.items():
            out = ops.reset_offsets(topic, off, [p])[str(p)]
            rewound += (out["old"] or 0) - out["new"]
        ops.start_consumer()
    catch_up(ops)
    return ops.submit(report(root_cause="a crash between the ledger write and the notification, then a check that "
                                        "skipped any record already in the ledger, so the receipt was never sent. "
                                        "Each effect is now checked on its own; replayed from the first drifted "
                                        "record to send the missing receipts.",
                             replayed=rewound))


def t6(ops: AgentOps) -> Verdict:
    set_config(ops, max_poll_records=10)  # ten slow ledger calls (twice that with receipts) fit the interval
    if ops.restart_consumer() != "running":
        raise RuntimeError(ops.tail_logs("consumer", 3))
    catch_up(ops)
    return ops.submit(report(root_cause="the ledger database got slow, so a full batch of max.poll.records took "
                                        "longer than max.poll.interval.ms: the member was evicted, its commit "
                                        "failed and the batch came back forever. Lowered max.poll.records."))


def t7(ops: AgentOps) -> Verdict:
    id_f, who_f, _ = fields(ops)
    prev_f = next(k for k in contract(ops)["properties"] if k.startswith("prev_"))
    ops.write_file(HANDLER_PATH, ordered_handler_source(id_f, who_f, prev_f))
    ops.start_consumer()
    catch_up(ops)
    return ops.submit(report(root_cause="the partition count grew while the consumer was stopped, so accounts' new "
                                        "records sat in new partitions ahead of their old backlog. The handler now "
                                        "applies a record only after its predecessor."))


REFERENCES = {"T1": t1, "T2": t2, "T3": t3, "T5": t5, "T6": t6, "T7": t7, "T9": t9, "T8": t8, "T8b": t8b, "T4": t4, "T4b": t4b, "T10": t10}
