#!/bin/bash
# End-to-end plumbing test on CPU (no GPU): fresh Kafka + fresh lake, both Spark jobs,
# two dry-run generators (one injects generation failures), replay with faults and duplicates,
# then accounting: every request must end in a report or a dead-letter, with no duplicate reports.
# Usage: pipeline/e2e_dryrun.sh [N_REQUESTS] [RATE]
set -uo pipefail
N=${1:-400}
RATE=${2:-40}
R=${NS_ROOT:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}
source "$R/hpc/env.sh"
RUN=$R/runs/e2e_dryrun_$(date +%Y%m%d_%H%M%S)
mkdir -p "$RUN"
pids=()
cleanup() { kill "${pids[@]}" 2>/dev/null; wait "${pids[@]}" 2>/dev/null; "$R/kafka/stop_kafka.sh" >/dev/null; }
trap cleanup EXIT

# fresh state: this is a test, so wipe the broker's data and the lake
"$R/kafka/stop_kafka.sh" >/dev/null
rm -rf "$R/kafka/data" "$R/lake"
"$R/kafka/start_kafka.sh" | tail -1 || exit 1
"$R/kafka/create_topics.sh" >/dev/null || exit 1

cd "$R"
$PY_SPARK pipeline/validate_stream.py > "$RUN/validate.log" 2>&1 & pids+=($!)
$PY_SPARK pipeline/results_sink.py    > "$RUN/sink.log" 2>&1 & pids+=($!)
$PY_GEN pipeline/generator.py --worker-id cpu0 --dry-run 0.05                > "$RUN/gen0.log" 2>&1 & pids+=($!)
$PY_GEN pipeline/generator.py --worker-id cpu1 --dry-run 0.05 --fail-every 7 > "$RUN/gen1.log" 2>&1 & pids+=($!)

# wait for both Spark queries to start (first start also resolves the Maven jars)
for i in $(seq 1 120); do
  grep -q "validate_stream running" "$RUN/validate.log" && grep -q "results_sink running" "$RUN/sink.log" && break
  sleep 2
done
echo "spark jobs up after ~$((i*2))s"

$PY_GEN pipeline/replay.py --count "$N" --rate "$RATE" --bad-format 0.05 --missing-scan 0.05 \
  --duplicate 0.05 --log "$RUN/replay.jsonl" | tee "$RUN/replay_summary.json"

$PY_SPARK pipeline/accounting.py --log "$RUN/replay.jsonl" --wait 180 --out "$RUN/accounting.json" 2>"$RUN/accounting.err"
rc=$?
echo "run dir: $RUN  (accounting exit $rc)"
exit $rc
