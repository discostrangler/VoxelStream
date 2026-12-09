#!/bin/bash
#SBATCH -J ns_alloc
#SBATCH --account=torch_pr_59_general
#SBATCH --gres=gpu:1
#SBATCH -c 8
#SBATCH --mem=48G
#SBATCH -t 00:45:00
#SBATCH -o bench/out/alloc_gpu_%j.log
# Allocator fragmentation check (bench/alloc_gpu.py): default allocator vs expandable_segments, 24 GiB cap
set -e
cd "${SLURM_SUBMIT_DIR:-.}"   # submit from the repository root
source hpc/env.sh
nvidia-smi -L
unset PYTORCH_CUDA_ALLOC_CONF
$PY_GEN bench/alloc_gpu.py --label default
PYTORCH_CUDA_ALLOC_CONF=expandable_segments:True $PY_GEN bench/alloc_gpu.py --label expandable
