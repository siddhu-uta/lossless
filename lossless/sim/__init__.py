"""Deterministic, in-process simulator of a Kafka-style pipeline."""

from lossless.sim import dlq
from lossless.sim.consumer import Consumer, ConsumerNotRunning, ListSink, PollResult, SimulatedCrash
from lossless.sim.context import HandlerContext, NoCurrentRecord
from lossless.sim.group import ConsumerGroup, GroupNotEmpty, OffsetReset
from lossless.sim.log import Deletion, Log, OffsetOutOfRange, Record, UnknownTopic
from lossless.sim.producer import Clock, Producer
from lossless.sim.schema import (
    Decoded, IncompatibleSchema, InvalidSchema, SchemaRegistry, SerializationError,
)
from lossless.sim.store import QueryRejected, SinkRow, SinkStore, SinkUnavailable
from lossless.sim.world import World

__all__ = [
    "Clock", "Consumer", "ConsumerGroup", "ConsumerNotRunning", "Decoded", "Deletion", "GroupNotEmpty",
    "HandlerContext", "IncompatibleSchema", "InvalidSchema", "ListSink", "Log", "NoCurrentRecord",
    "OffsetOutOfRange", "OffsetReset", "PollResult", "QueryRejected", "Producer", "Record", "SchemaRegistry",
    "SerializationError", "SimulatedCrash", "SinkRow", "SinkStore", "SinkUnavailable", "UnknownTopic", "World", "dlq",
]
