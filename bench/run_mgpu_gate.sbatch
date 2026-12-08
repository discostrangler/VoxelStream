#!/bin/bash
#SBATCH -J ns_mgpu_gate
#SBATCH -c 1
#SBATCH --mem=4G
#SBATCH -t 00:05:00
#SBATCH -o bench/out/mgpu_gate_%j.log
cd "${SLURM_SUBMIT_DIR:-.}"
source hpc/env.sh
$PY_GEN bench/mgpu_gate.py bench/out/mgpu_short bench/out/gpu_util_${SHORT_JOB}.csv
