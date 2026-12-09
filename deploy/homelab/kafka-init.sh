#!/usr/bin/env bash
# Idempotent topic creation for the NeuroStream event pipeline (runs inside the Kafka image).
set -euo pipefail
BS=${KAFKA_BOOTSTRAP:-kafka:9092}
K=${KAFKA_HOME:-/opt/kafka}/bin

# Event-driven pipeline (the final architecture)
for spec in uploads:4 study.events:4 draft.jobs:4 draft.retry.5s:1 draft.retry.30s:1 study.dlq:1; do
  "$K/kafka-topics.sh" --bootstrap-server "$BS" --create --if-not-exists \
      --topic "${spec%%:*}" --partitions "${spec##*:}" --replication-factor 1
done
"$K/kafka-topics.sh" --bootstrap-server "$BS" --create --if-not-exists \
    --topic study.state --partitions 4 --replication-factor 1 \
    --config cleanup.policy=compact --config min.cleanable.dirty.ratio=0.1 --config segment.ms=60000

# Legacy phase-0 pipeline topics (pipeline/ scripts, demo recording)
for spec in requests:4 validated:4 results:4 dead-letter:1; do
  "$K/kafka-topics.sh" --bootstrap-server "$BS" --create --if-not-exists \
      --topic "${spec%%:*}" --partitions "${spec##*:}" --replication-factor 1
done

"$K/kafka-topics.sh" --bootstrap-server "$BS" --describe | grep -E '^Topic' || true
echo "kafka-init done"
