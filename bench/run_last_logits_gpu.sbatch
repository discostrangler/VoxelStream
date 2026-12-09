#!/bin/bash
#SBATCH -J ns_lastlogits
#SBATCH --account=torch_pr_59_general
#SBATCH --gres=gpu:1
#SBATCH -c 8
#SBATCH --mem=48G
#SBATCH -t 01:00:00
#SBATCH -o bench/out/last_logits_gpu_%j.log
# Prefill logits for the last position only (bench/last_logits_gpu.py): quality vs full logits, largest batch under 24 GiB
set -e
cd "${SLURM_SUBMIT_DIR:-.}"   # submit from the repository root
source hpc/env.sh
nvidia-smi -L
$PY_GEN bench/last_logits_gpu.py --quick --out bench/out/last_logits_gpu_quick
$PY_GEN bench/last_logits_gpu.py --out bench/out/last_logits_gpu
