#!/bin/bash
#SBATCH -J ns_encchunk
#SBATCH --account=torch_pr_59_general
#SBATCH --gres=gpu:1
#SBATCH -c 8
#SBATCH --mem=48G
#SBATCH -t 01:00:00
#SBATCH -o bench/out/encoder_chunk_gpu_%j.log
# fMRI-encoder micro-batching: encoder peak, quality vs unchunked, largest batch under 24 GiB (bench/encoder_chunk_gpu.py)
set -e
cd "${SLURM_SUBMIT_DIR:-.}"   # submit from the repository root
source hpc/env.sh
nvidia-smi -L
$PY_GEN bench/encoder_chunk_gpu.py --quick --out bench/out/encoder_chunk_gpu_quick
$PY_GEN bench/encoder_chunk_gpu.py --out bench/out/encoder_chunk_gpu
