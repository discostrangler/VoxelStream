#!/bin/bash
#SBATCH -J ns_record_events
#SBATCH --account=torch_pr_59_general
#SBATCH -c 16
#SBATCH --mem=96G
#SBATCH -t 00:45:00
#SBATCH -o bench/out/record_events_%j.log
# Record the event-driven pipeline for the demo site (events/record_demo.py).
#   GPU, real model:  sbatch --gres=gpu:1 events/run_record_demo.sbatch
#   CPU plumbing:     sbatch events/run_record_demo.sbatch --dry-run 0.3 --out demo/recorded_events_dry
cd "${SLURM_SUBMIT_DIR:-.}"   # submit from the repository root
source hpc/env.sh
export SPARK_DRIVER_MEMORY=3g
nvidia-smi -L 2>/dev/null
$PY_SPARK events/tests/test_statemachine.py || exit 1
$PY_GEN events/record_demo.py "$@"
