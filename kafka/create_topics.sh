#!/bin/bash
# Create the four NeuroStream topics (idempotent).
#   requests     : hospital upload requests (4 partitions -> up to 4 processing lanes)
#   validated    : requests that passed Spark validation, consumed by the GPU generators
#   results      : finished drafts from the GPU generators
#   dead-letter  : requests that could not be served, with a reason
set -euo pipefail
module load openjdk/21.0.3
R=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
K=$R/tools/kafka/bin
BS=$(cat "$R/kafka/bootstrap.txt")
for t in requests:4 validated:4 results:4 dead-letter:1; do
  "$K/kafka-topics.sh" --bootstrap-server "$BS" --create --if-not-exists \
    --topic "${t%%:*}" --partitions "${t##*:}" --replication-factor 1
done
"$K/kafka-topics.sh" --bootstrap-server "$BS" --describe
