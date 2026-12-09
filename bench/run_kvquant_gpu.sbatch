#!/bin/bash
#SBATCH -J ns_kvquant
#SBATCH --account=torch_pr_59_general
#SBATCH --gres=gpu:1
#SBATCH -c 8
#SBATCH --mem=48G
#SBATCH -t 02:00:00
#SBATCH -o bench/out/kvquant_gpu_%j.log
# Nested-codebook KV-cache eval (bench/kvquant_gpu.py): unit tests, a quick plumbing pass, then the full run.
set -e
cd "${SLURM_SUBMIT_DIR:-.}"   # submit from the repository root
source hpc/env.sh
nvidia-smi -L
$PY_GEN pipeline/tests/test_kvquant.py
$PY_GEN bench/kvquant_gpu.py --quick --out bench/out/kvquant_gpu_quick
$PY_GEN bench/kvquant_gpu.py --out bench/out/kvquant_gpu
