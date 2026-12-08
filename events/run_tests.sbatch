#!/bin/bash
#SBATCH -J ns_events_tests
#SBATCH --account=torch_pr_60_general
#SBATCH --partition=cpu_short
#SBATCH --qos=cpu48
#SBATCH -c 16
#SBATCH --mem=60G
#SBATCH -t 02:30:00
#SBATCH -o bench/out/events_tests_%j.log
# Phase 1 event-driven pipeline: unit tests, then the six failure scenarios. CPU only (dry-run workers).
export SPARK_DRIVER_MEMORY=3g
cd "${SLURM_SUBMIT_DIR:-.}"   # submit from the repository root
source hpc/env.sh
$PY_SPARK events/tests/test_statemachine.py || exit 1
$PY_SPARK events/failure_tests.py "$@"
