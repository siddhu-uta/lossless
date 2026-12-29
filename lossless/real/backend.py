"""Run a task on a real broker: `make(task_id, seed, BrokerBackend("localhost:19092"))`.

The incident, the agent's tools and the verifier are unchanged; the log, the
consumer group and the consumer are the broker's (lossless.real.broker and
lossless.real.consumer). Each backend gets its own namespace on the broker, so
episodes never share topics or groups; close() removes it.
"""

from __future__ import annotations

from typing import Any

from lossless.real.broker import Broker, KafkaLog
from lossless.real.consumer import RealConsumer, RealGroup
from lossless.tasks.base import Backend


class BrokerBackend(Backend):
    name = "broker"
    verify_overrides = {
        # A real rebalance takes seconds, and a verification forces two plus a restart.
        "deadline_s": 600.0,
        # No stall stop: it assumes polls are deterministic. On a broker under load, a slow
        # rebalance gives many quick polls with nothing assigned, and the drain would stop on a
        # healthy pipeline (found by the fidelity suite: 4 runs of T8b on Kafka).
        "stall_polls": None,
    }

    def __init__(self, bootstrap: str, namespace: str | None = None) -> None:
        self.broker = Broker(bootstrap, namespace)
        self.name = f"broker {bootstrap}"

    def log(self) -> KafkaLog:
        return KafkaLog(self.broker)

    def group(self, group_id: str, topics: list[str]) -> RealGroup:
        return RealGroup(self.broker, group_id, topics)

    def consumer(self, member_id: str, group: Any, log: Any, topics: list[str], handler: Any,
                 sink: Any, **kw: Any) -> RealConsumer:
        return RealConsumer(member_id, group, log, topics, handler, sink, **kw)

    def close(self) -> None:
        self.broker.drop_namespace()
        self.broker.close()
