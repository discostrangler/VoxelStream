#!/bin/bash
#SBATCH -J neurostream_smoke
#SBATCH --account=torch_pr_59_general
#SBATCH --gres=gpu:1
#SBATCH -c 8
#SBATCH --mem=64G
#SBATCH -t 01:00:00
#SBATCH -o outputs/smoke/slurm_%j.log
# GPU smoke test: MindLLM on 20 subject-1 test trials x 4 tasks, plus wrong-study control.
cd "${SLURM_SUBMIT_DIR:-.}"   # submit from the repository root
source hpc/env.sh
cd MindLLM
export WANDB_MODE=disabled    # also makes the model use sdpa attention instead of flash-attn
export HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1
export PYTHONPATH=$PWD
nvidia-smi -L
$PY_GEN ../scripts/smoke_test.py --n 20 --out ../outputs/smoke
