#!/bin/bash
# Real MindLLM worker on the Mac GPU (MPS), joined to the homelab Kafka over the tailnet.
#   nohup caffeinate -is bash deploy/mac/run_worker.sh > .setup/worker.log 2>&1 &
set -euo pipefail
ROOT="$HOME/dev/bigdata-project-prod"
cd "$ROOT"

export NS_DEVICE=mps
export PYTORCH_ENABLE_MPS_FALLBACK=1        # ops MPS lacks -> CPU instead of crashing
export NS_SKIP_SCORING_METRICS=1            # no SPICE/METEOR init (jar downloads / java spawns)
export WANDB_MODE=disabled                  # -> sdpa attention, no wandb
export KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-100.114.195.10:29092}"

exec "$ROOT/.venv/bin/python" events/worker.py --worker-id mac-m4 "$@"
