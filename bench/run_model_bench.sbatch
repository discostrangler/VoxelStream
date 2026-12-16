#!/bin/bash
#SBATCH -J ns_model_bench
#SBATCH --gres=gpu:1
#SBATCH -c 8
#SBATCH --mem=96G
#SBATCH -t 02:00:00
#SBATCH -o bench/out/model_bench_%j.log
# Model alone on one GPU: parity (original vs batched path), batching sweep, quality + wrong-study control.
cd "${SLURM_SUBMIT_DIR:-.}"   # submit from the repository root
source hpc/env.sh
nvidia-smi -L
$PY_GEN bench/model_bench.py --out bench/out/${OUT_TAG:-h100} --n ${N:-50} "$@"
