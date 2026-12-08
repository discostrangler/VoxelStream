#!/bin/bash
# Record a real pipeline run for the presentation demo.
#   GEN=""            real MindLLM on the GPU (default; run inside a GPU job)
#   GEN="--dry-run 0.35"  CPU placeholder drafts (plumbing check)
# Fresh broker + lake, both Spark jobs, two generators (one injects failures -> retries),
# steady traffic with faults and duplicates, then a burst so the queue visibly builds and drains.
set -uo pipefail
R=${NS_ROOT:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}
source "$R/hpc/env.sh"
OUT=${OUT:-$R/demo/recorded_run}
GEN=${GEN-}
rm -rf "$OUT"; mkdir -p "$OUT"
pids=()
cleanup() { kill "${pids[@]}" 2>/dev/null; wait "${pids[@]}" 2>/dev/null; "$R/kafka/stop_kafka.sh" >/dev/null; }
trap cleanup EXIT

"$R/kafka/stop_kafka.sh" >/dev/null
rm -rf "$R/kafka/data" "$R/lake"
"$R/kafka/start_kafka.sh" | tail -1 || exit 1
"$R/kafka/create_topics.sh" >/dev/null || exit 1
cd "$R"
$PY_SPARK pipeline/validate_stream.py > "$OUT/validate.log" 2>&1 & pids+=($!)
$PY_SPARK pipeline/results_sink.py    > "$OUT/sink.log" 2>&1 & pids+=($!)
$PY_GEN pipeline/generator.py --worker-id gpu-a $GEN                > "$OUT/gpu-a.log" 2>&1 & pids+=($!)
$PY_GEN pipeline/generator.py --worker-id gpu-b $GEN --fail-every 9 > "$OUT/gpu-b.log" 2>&1 & pids+=($!)
for i in $(seq 1 120); do
  grep -q "validate_stream running" "$OUT/validate.log" && grep -q "results_sink running" "$OUT/sink.log" \
    && grep -q '"event": "ready"' "$OUT/gpu-a.log" && grep -q '"event": "ready"' "$OUT/gpu-b.log" && break
  sleep 2
done
sleep 5
$PY_GEN pipeline/replay.py --count 150 --rate 3 --bad-format 0.04 --missing-scan 0.04 --duplicate 0.04 \
  --seed 7 --run-id steady --log "$OUT/replay.jsonl" | grep '^{"run_id"' >> "$OUT/replay_summary.jsonl"
$PY_GEN pipeline/replay.py --burst 60 --seed 11 --run-id burst --log "$OUT/replay.jsonl" | grep '^{"run_id"' >> "$OUT/replay_summary.jsonl"
$PY_SPARK pipeline/accounting.py --log "$OUT/replay.jsonl" --wait 180 --out "$OUT/accounting.json" > /dev/null 2>"$OUT/accounting.err"
echo "accounting exit $?"
cp -r "$R/lake" "$OUT/lake"   # keep this run's tables; the shared lake is wiped by the next test
rm -rf "$OUT/kafka_data_backup"; cp -r "$R/kafka/data" "$OUT/kafka_data_backup"
if [ -n "${SITE:-}" ]; then   # export the site data while the broker is still up
  mkdir -p "$SITE"
  OUT="$SITE" $PY_GEN demo/export_kafka.py || exit 1
  RUN="$OUT" OUT="$SITE" $PY_SPARK demo/export_demo_data.py || exit 1
  RUN="$OUT" OUT="$SITE" $PY_SPARK demo/export_lake.py || exit 1
  echo "site data exported to $SITE"
fi
