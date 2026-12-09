#!/bin/bash
#SBATCH -J ns_app_test
#SBATCH --account=torch_pr_60_general
#SBATCH --partition=cpu_short
#SBATCH --qos=cpu48
#SBATCH -c 16
#SBATCH --mem=60G
#SBATCH -t 01:00:00
#SBATCH -o bench/out/app_test_%j.log
# Review app end to end on CPU: events/serve.py --dry-run in the background, events/tests/app_e2e.py against it.
cd "${SLURM_SUBMIT_DIR:-.}"   # submit from the repository root
source hpc/env.sh
export SPARK_DRIVER_MEMORY=3g NS_LAKE=$NS_ROOT/lake_app
TOKEN=$(head -c 12 /dev/urandom | od -An -tx1 | tr -d ' \n')
$PY_SPARK events/tests/test_statemachine.py || exit 1
$PY_SPARK events/serve.py --dry-run 0.5 --token "$TOKEN" > bench/out/app_test_${SLURM_JOB_ID}.serve.log 2>&1 &
SERVE=$!
for i in $(seq 1 120); do grep -q '"serving"\|^serving' bench/out/app_test_${SLURM_JOB_ID}.serve.log && break; sleep 5; done
$PY_SPARK events/tests/app_e2e.py --url http://localhost:8050 --token "$TOKEN" --out bench/out/review_app_e2e.json
RC=$?
kill $SERVE; wait $SERVE
echo "E2E exit $RC"; exit $RC
