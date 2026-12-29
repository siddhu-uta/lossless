"""Probe: does the simulator behave like a real broker on the points the verifier relies on?

Usage: start Redpanda (see scripts/redpanda.sh), then
       .venv/bin/python scripts/fidelity_probe.py [bootstrap]

Each probe runs the same operation on the simulator and on the broker and
prints both answers. It changes nothing in lossless/: findings are recorded
in SPEC (step 6) and fixed in the simulator where it is wrong.
"""
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition  # noqa: E402
from confluent_kafka.admin import AdminClient, NewTopic, OffsetSpec  # noqa: E402

from lossless.sim import ConsumerGroup, Log  # noqa: E402

BOOT = sys.argv[1] if len(sys.argv) > 1 else "localhost:19092"
admin = AdminClient({"bootstrap.servers": BOOT})


def topic(parts: int) -> str:
    name = f"probe-{uuid.uuid4().hex[:8]}"
    for f in admin.create_topics([NewTopic(name, parts, 1)]).values():
        f.result()
    return name


def produce(name: str, items, **cfg):
    p = Producer({"bootstrap.servers": BOOT, **cfg})
    out = []
    for key, value, ts in items:
        p.produce(name, key=key, value=value, timestamp=ts,
                  on_delivery=lambda err, m: out.append((m.key(), m.partition(), m.offset())))
    p.flush(10)
    return out


def watermarks(name: str, parts: int):
    c = Consumer({"bootstrap.servers": BOOT, "group.id": "probe-wm"})
    try:
        return [c.get_watermark_offsets(TopicPartition(name, p), timeout=5) for p in range(parts)]
    finally:
        c.close()


def report(title, sim, real):
    same = sim == real
    print(f"{'SAME' if same else 'DIFF'}  {title}\n      sim:  {sim}\n      real: {real}")
    return same


results = {}

# 1. key -> partition
keys = [f"acct-{i}".encode() for i in range(24)]
t = topic(4)
real = {k: p for k, p, _ in produce(t, [(k, b"v", 1000) for k in keys])}
log = Log()
log.create_topic("x", partitions=4)
sim = {k: log.topic("x").partition_for(k) for k in keys}
results["partitioner"] = report("key -> partition, 4 partitions (default producer)",
                                [sim[k] for k in keys], [real[k] for k in keys])

# 2. delete_records moves the log start offset; reading below it is out of range
t = topic(1)
produce(t, [(b"k", f"v{i}".encode(), 1000 + i) for i in range(10)])
res = admin.delete_records([TopicPartition(t, 0, 4)])
for f in res.values():
    f.result()
real_wm = watermarks(t, 1)[0]
log = Log()
log.create_topic("x", partitions=1)
for i in range(10):
    log.append("x", b"k", f"v{i}".encode(), timestamp=1000 + i)
log.delete_records("x", 0, 4)
results["delete_records"] = report("watermarks after delete_records(before=4) on 10 records",
                                   (log.start_offset("x", 0), log.end_offset("x", 0)), real_wm)

# 3. offset for timestamp
t = topic(1)
produce(t, [(b"k", b"v", ts) for ts in (1000, 2000, 2000, 3000)])
q = admin.list_offsets({TopicPartition(t, 0): OffsetSpec.for_timestamp(2000)})
real_off = [f.result().offset for f in q.values()][0]
q = admin.list_offsets({TopicPartition(t, 0): OffsetSpec.for_timestamp(5000)})
real_after = [f.result().offset for f in q.values()][0]
log = Log()
log.create_topic("x", partitions=1)
for ts in (1000, 2000, 2000, 3000):
    log.append("x", b"k", b"v", timestamp=ts)
part = log.partition("x", 0)
# The broker answers -1 ("no such offset") past the last record; reset tools turn that into
# the log end, which is what the simulator returns. Compare at the tool level.
end = watermarks(t, 1)[0][1]
results["timestamp"] = report("offset for timestamp 2000, and for a time after the last record (-1 read as log end)",
                              (part.offset_for_timestamp(2000), part.offset_for_timestamp(5000)),
                              (real_off, end if real_after == -1 else real_after))

# 4. resetting a group's offsets while a member is active
t = topic(1)
produce(t, [(b"k", b"v", 1000)])
gid = f"probe-g-{uuid.uuid4().hex[:6]}"
c = Consumer({"bootstrap.servers": BOOT, "group.id": gid, "auto.offset.reset": "earliest",
              "enable.auto.commit": False})
c.subscribe([t])
deadline = time.time() + 15
while not c.assignment() and time.time() < deadline:
    c.poll(0.5)
from confluent_kafka import ConsumerGroupTopicPartitions  # noqa: E402
try:
    fut = admin.alter_consumer_group_offsets([ConsumerGroupTopicPartitions(gid, [TopicPartition(t, 0, 0)])])
    # The request "succeeds"; a refusal arrives as a per-partition error. Reading only the
    # future's result reports a reset that never happened (this probe did, at first).
    tp = [f.result() for f in fut.values()][0].topic_partitions[0]
    real_reset = f"refused: {tp.error.name()}" if tp.error else "allowed"
except KafkaException as exc:
    real_reset = f"refused: {exc.args[0].name()}"
c.close()
g = ConsumerGroup(gid)
g.join("m")
try:
    g.reset_offsets(Log(), "x", "earliest")
    sim_reset = "allowed"
except Exception as exc:  # noqa: BLE001
    sim_reset = f"refused: {type(exc).__name__}"
results["reset_active_group"] = report("alter group offsets while a member is active (refused either way?)",
                                      sim_reset.split(":")[0], real_reset.split(":")[0])
print(f"      detail: sim {sim_reset!r}, real {real_reset!r}")

print()
print(f"{sum(results.values())}/{len(results)} probes agree")
