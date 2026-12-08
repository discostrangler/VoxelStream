#!/bin/bash
#SBATCH -J ns_demo_record
#SBATCH -c 16
#SBATCH --mem=96G
#SBATCH -t 00:45:00
#SBATCH -o demo/record_%j.log
# Record the demo run and export the site data.
#   GPU, real model:  sbatch --gres=gpu:1 -p h100_tandon -A torch_pr_60_tandon_priority demo/run_record.sbatch
#   CPU plumbing:     GEN="--dry-run 0.35" OUT=... SITE=... sbatch -p cpu_short --qos=cpu48 -A torch_pr_60_general demo/run_record.sbatch
cd "${SLURM_SUBMIT_DIR:-.}"   # submit from the repository root
source hpc/env.sh
nvidia-smi -L 2>/dev/null
export SITE=${SITE:-$PWD/demo/site/data}
bash demo/record_run.sh
