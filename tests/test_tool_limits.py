"""Tool results are bounded where the agent can see it (SPEC §4, v0.8).

An agent harness may cut long tool results in the middle (verifiers 0.5 does, past
20,000 bytes), silently hiding data. So no result exceeds MAX_RESULT_BYTES, and
nothing is cut without the agent being able to tell.
"""

import json

import pytest

from lossless.tasks import AgentOps, make
from lossless.tasks.ops import MAX_RESULT_BYTES, ToolError
from lossless.tasks.reference import read_partition, read_text


def size(v) -> int:  # noqa: ANN001
    return len((v if isinstance(v, str) else json.dumps(v, separators=(",", ":"))).encode())


@pytest.fixture
def t8():
    ep = make("T8", 0)
    yield AgentOps(ep)
    if ep.world.consumer.state == "running":
        ep.world.consumer.stop()


def test_a_large_read_returns_whole_records_that_fit_and_reading_on_gets_the_rest(t8):
    topic = "refunds" if "refunds" in t8.describe_cluster()["topics"] else next(iter(t8.describe_cluster()["topics"]))
    info = t8.describe_cluster()["topics"][topic]
    p = max(range(info["partitions"]), key=lambda i: info["end_offsets"][i] - info["start_offsets"][i])
    start, end = info["start_offsets"][p], info["end_offsets"][p]
    batch = t8.read_records(topic, p, start, 200)
    assert size(batch) <= MAX_RESULT_BYTES
    assert [r["offset"] for r in batch] == list(range(start, start + len(batch)))  # a prefix, nothing skipped
    everything = read_partition(t8, topic, p, start, end)
    assert [r["offset"] for r in everything] == list(range(start, end))


def test_a_large_file_is_refused_whole_and_read_in_pages(t8):
    export = next(f for f in t8.list_files() if f.startswith("exports/"))
    whole = t8._ep.world.files[export]
    assert size(whole) > MAX_RESULT_BYTES  # the case that matters: T8's export is too big for one result
    with pytest.raises(ToolError, match="read it in parts with start_line and max_lines"):
        t8.read_file(export)
    assert read_text(t8, export) == whole
    assert t8.read_file(export, 2, 1) == whole.splitlines(keepends=True)[1]
    with pytest.raises(ToolError, match="at least 1"):
        t8.read_file(export, 0)


def test_a_large_query_is_refused_not_cut(t8):
    with pytest.raises(ToolError, match="select fewer columns or rows"):
        t8.query_sink("SELECT * FROM ledger")
    (n,), = t8.query_sink("SELECT COUNT(*) FROM ledger")
    assert n > 0


def test_logs_keep_the_newest_lines_that_fit(t8):
    t8._ep.world.consumer.logs.extend(f"INFO line {i} " + "x" * 200 for i in range(200))
    out = t8.tail_logs("consumer", 200)
    assert size(out) <= MAX_RESULT_BYTES and out[-1].startswith("INFO line 199 ")
    assert out == t8._ep.world.consumer.logs[-len(out):]


def test_the_limit_is_under_the_harness_cut():
    assert MAX_RESULT_BYTES <= 20_000 - 1_000  # verifiers 0.5 keeps head and tail past 20,000 bytes
