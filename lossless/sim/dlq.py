"""Dead-letter records, using Spring Kafka's header names and encodings.

Spring's DeadLetterPublishingRecoverer writes the original topic as UTF-8, the
partition as a 4-byte big-endian int, and the offset and timestamp as 8-byte
big-endian longs. Matching it means a Spring developer reads these records
without translation, and the fidelity suite can compare against real Spring
output.

Decision (v0.2): when a record that came from the DLQ is dead-lettered again,
its original-* headers are kept, because they point at the record's true
origin in the source topic. That origin is what check C4 accounts for. Only
the exception message is replaced.
"""

from __future__ import annotations

from lossless.sim.log import Headers, Log, Record

ORIGINAL_TOPIC = "kafka_dlt-original-topic"
ORIGINAL_PARTITION = "kafka_dlt-original-partition"
ORIGINAL_OFFSET = "kafka_dlt-original-offset"
ORIGINAL_TIMESTAMP = "kafka_dlt-original-timestamp"
EXCEPTION_MESSAGE = "kafka_dlt-exception-message"

_ORIGIN_HEADERS = (ORIGINAL_TOPIC, ORIGINAL_PARTITION, ORIGINAL_OFFSET, ORIGINAL_TIMESTAMP)
MAX_MESSAGE_BYTES = 1024

Origin = tuple[str, int, int]


def origin(record: Record) -> Origin | None:
    """Where a dead-lettered record first came from, or None if it has no DLT headers."""
    topic = record.header(ORIGINAL_TOPIC)
    partition = record.header(ORIGINAL_PARTITION)
    offset = record.header(ORIGINAL_OFFSET)
    if topic is None or partition is None or offset is None:
        return None
    if len(partition) != 4 or len(offset) != 8:
        return None
    return (
        topic.decode(),
        int.from_bytes(partition, "big", signed=True),
        int.from_bytes(offset, "big", signed=True),
    )


def dead_letter(log: Log, record: Record, error: str, *, dlq_topic: str, timestamp: int) -> Record:
    """Publish `record` to `dlq_topic` with its origin and the error. Key and value are kept."""
    message = error.encode()[:MAX_MESSAGE_BYTES]
    if origin(record) is not None:
        kept = tuple((k, v) for k, v in record.headers if k != EXCEPTION_MESSAGE)
        headers: Headers = kept + ((EXCEPTION_MESSAGE, message),)
    else:
        base = tuple((k, v) for k, v in record.headers
                     if k not in _ORIGIN_HEADERS and k != EXCEPTION_MESSAGE)
        headers = base + (
            (ORIGINAL_TOPIC, record.topic.encode()),
            (ORIGINAL_PARTITION, record.partition.to_bytes(4, "big", signed=True)),
            (ORIGINAL_OFFSET, record.offset.to_bytes(8, "big", signed=True)),
            (ORIGINAL_TIMESTAMP, record.timestamp.to_bytes(8, "big", signed=True)),
            (EXCEPTION_MESSAGE, message),
        )
    # Spring's default: the same partition number, when the DLT has that many.
    n = len(log.topic(dlq_topic).partitions)
    partition = record.partition if record.partition < n else None
    return log.append(dlq_topic, record.key, record.value, timestamp=timestamp,
                      headers=headers, partition=partition)


def entries(log: Log, dlq_topic: str) -> list[tuple[Origin | None, Record]]:
    """Every record still in the DLQ, with its origin. Records without valid DLT
    headers come back with origin None: something wrote to the DLQ by hand."""
    out = []
    for part in log.topic(dlq_topic).partitions:
        for r in part.records():
            out.append((origin(r), r))
    return out
