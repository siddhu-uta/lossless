#!/bin/sh
# Start or stop a single-node Apache Kafka (KRaft) for the fidelity suite (SPEC §8).
# Usage: scripts/kafka.sh up|down
# Kafka API on localhost:29092. Runs beside Redpanda (19092) so every probe can compare both.
set -e
NAME=lossless-kafka
IMAGE=${KAFKA_IMAGE:-apache/kafka:latest}
case "$1" in
  up)
    docker rm -f "$NAME" >/dev/null 2>&1 || true
    docker run -d --name "$NAME" -p 29092:9092 \
      -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
      -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
      -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:29092 \
      -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
      -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
      -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
      -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
      -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
      -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
      "$IMAGE" >/dev/null
    for i in $(seq 1 60); do
      docker exec "$NAME" /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 >/dev/null 2>&1 && break
      sleep 1
    done
    docker exec "$NAME" /opt/kafka/bin/kafka-topics.sh --version 2>/dev/null | head -1
    ;;
  down)
    docker rm -f "$NAME" >/dev/null
    ;;
  *) echo "usage: $0 up|down"; exit 2 ;;
esac
