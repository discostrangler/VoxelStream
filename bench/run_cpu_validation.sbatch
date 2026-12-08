#!/bin/bash
#SBATCH -J ns_cpu_validation
#SBATCH --account=torch_pr_60_general
#SBATCH --partition=cpu_short
#SBATCH --qos=cpu48
#SBATCH -c 16
#SBATCH --mem=60G
#SBATCH -t 01:30:00
#SBATCH -o bench/out/cpu_validation_%j.log
# After any pipeline change: unit tests, the six failure scenarios (fake workers), then the Spark ceiling
# (fake 2 ms drafts, so only Spark can limit) with the lake writer's per-batch timing.
export SPARK_DRIVER_MEMORY=3g
cd "${SLURM_SUBMIT_DIR:-.}"   # submit from the repository root
source hpc/env.sh
$PY_SPARK events/tests/test_statemachine.py || exit 1
$PY_SPARK events/tests/test_batch_window.py || exit 1
$PY_SPARK events/failure_tests.py | tee /dev/stderr | grep -q '^SUMMARY .*false' && { echo "FAILURE TESTS DID NOT ALL PASS"; exit 1; }
$PY_SPARK bench/pipeline_bench.py --out bench/out/spark_ceiling_${TAG:-v2} --dry-run 0.002 --configs 32x4 --cap-n 3000 --steps capacity
