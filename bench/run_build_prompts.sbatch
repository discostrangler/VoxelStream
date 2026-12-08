#!/bin/bash
#SBATCH -J ns_build_prompts
#SBATCH --account=torch_pr_60_general
#SBATCH --partition=cpu_short
#SBATCH --qos=cpu48
#SBATCH -c 4
#SBATCH --mem=60G
#SBATCH -t 01:00:00
#SBATCH -o bench/out/build_prompts_%j.log
cd "${SLURM_SUBMIT_DIR:-.}"   # submit from the repository root
source hpc/env.sh
$PY_GEN bench/build_prompts.py "$@"
