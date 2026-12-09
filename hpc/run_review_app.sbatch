#!/bin/bash
#SBATCH -J ns_review_app
#SBATCH --account=torch_pr_59_general
#SBATCH -c 16
#SBATCH --mem=64G
#SBATCH --gres=gpu:l40s:1
#SBATCH -t 03:00:00
#SBATCH -o bench/out/review_app_gpu_%j.log
# The review app with real MindLLM on one GPU, until the time limit (or scancel). The link and the ssh
# tunnel command are on the "serving" line of the log.
cd "${SLURM_SUBMIT_DIR:-.}"   # submit from the repository root
source hpc/env.sh >/dev/null 2>&1
export SPARK_DRIVER_MEMORY=3g NS_LAKE=$NS_ROOT/lake_app
$PY_SPARK events/serve.py --workers 1 --batch-size 8 --hours 2.9 "$@"
