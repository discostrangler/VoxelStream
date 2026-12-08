#!/bin/bash
# Topics for the event-driven pipeline (Phase 1). study.state is compacted: one latest record per study.
set -euo pipefail
module load openjdk/21.0.3
R=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
K=$R/tools/kafka/bin
BS=$(cat "$R/kafka/bootstrap.txt")
for t in uploads:4 study.events:4 draft.jobs:4 draft.retry.5s:1 draft.retry.30s:1 study.dlq:1; do
  "$K/kafka-topics.sh" --bootstrap-server "$BS" --create --if-not-exists --topic "${t%%:*}" --partitions "${t##*:}" --replication-factor 1
done
"$K/kafka-topics.sh" --bootstrap-server "$BS" --create --if-not-exists --topic study.state --partitions 4 --replication-factor 1 \
  --config cleanup.policy=compact --config min.cleanable.dirty.ratio=0.1 --config segment.ms=60000
"$K/kafka-topics.sh" --bootstrap-server "$BS" --describe | grep -E "^Topic" || true
