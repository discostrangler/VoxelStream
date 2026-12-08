#!/bin/bash
#SBATCH -J ns_pipeline_bench
#SBATCH --gres=gpu:1
#SBATCH -c 16
#SBATCH --mem=128G
#SBATCH -t 04:00:00
#SBATCH -o bench/out/pipeline_bench_%j.log
# Event-driven pipeline + real MindLLM workers on one GPU: capacity, load sweep, bursts, parity.
# Pass bench args after the script; for a CPU check of the script itself: --dry-run 0.1 (no GPU needed).
export SPARK_DRIVER_MEMORY=4g
cd "${SLURM_SUBMIT_DIR:-.}"   # submit from the repository root
source hpc/env.sh
nvidia-smi -L 2>/dev/null
# GPU utilization and memory every second, for the whole run
command -v nvidia-smi >/dev/null && nvidia-smi --query-gpu=timestamp,index,utilization.gpu,memory.used --format=csv,noheader -l 1 \
  > bench/out/gpu_util_${SLURM_JOB_ID:-local}.csv &
$PY_SPARK bench/pipeline_bench.py "$@"
