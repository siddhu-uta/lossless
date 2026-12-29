#!/bin/sh
# Start or stop a single-node Redpanda for the fidelity suite (SPEC §8).
# Usage: scripts/redpanda.sh up|down
# Kafka API on localhost:19092. Dev-container mode: no fsync, small memory, one core.
set -e
NAME=lossless-redpanda
IMAGE=${REDPANDA_IMAGE:-docker.redpanda.com/redpandadata/redpanda:v26.3.2}  # pinned; digest sha256:ba4172f2ca0b...
case "$1" in
  up)
    docker rm -f "$NAME" >/dev/null 2>&1 || true
    docker run -d --name "$NAME" -p 19092:19092 "$IMAGE" redpanda start \
      --mode dev-container --smp 1 --memory 1G --overprovisioned \
      --kafka-addr internal://0.0.0.0:9092,external://0.0.0.0:19092 \
      --advertise-kafka-addr internal://localhost:9092,external://localhost:19092 >/dev/null
    for i in $(seq 1 60); do
      docker exec "$NAME" rpk cluster health 2>/dev/null | grep -q "Healthy:.*true" && break
      sleep 1
    done
    docker exec "$NAME" rpk version | head -1
    ;;
  down)
    docker rm -f "$NAME" >/dev/null
    ;;
  *) echo "usage: $0 up|down"; exit 2 ;;
esac
