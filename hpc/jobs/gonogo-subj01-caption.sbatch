#!/bin/bash
#SBATCH -J neurostream-gonogo
#SBATCH --gres=gpu:1
#SBATCH -c 16
#SBATCH --mem=100G
#SBATCH --time=02:00:00
#SBATCH --output=/scratch/%u/BIGDATA/bigdata-final-project/slurm_logs/%x_%j.out
#SBATCH --error=/scratch/%u/BIGDATA/bigdata-final-project/slurm_logs/%x_%j.err

# Go/no-go: official MindLLM evaluation path on real data, subject 1, coco-caption task.
# Limited to the first 8 test batches to prove the path end to end without a long run.
# SDPA attention (WANDB_MODE=disabled) instead of flash-attn for the first pass.

# Race guard: account/partition are passed on the sbatch command line, and the
# same script is submitted once per account. First racer to actually start
# claims the marker file; any other racer that starts after that self-cancels.
# A marker held by a job that already ended without success is taken over, so
# a failed winner does not dead-lock the race. The checker job
# (gonogo-race-checker.sbatch) cancels still-pending racers once one is running.
MARKER=/scratch/$USER/BIGDATA/bigdata-final-project/slurm_logs/gonogo-race.winner
owner=$(cat "$MARKER" 2>/dev/null || true)
takeover=false
if [ -n "$owner" ]; then
    ostate=$(sacct -j "$owner" -X -n -P -o State 2>/dev/null | head -n1)
    if [ "$ostate" = "PENDING" ] || [ "$ostate" = "RUNNING" ] || [ "$ostate" = "COMPLETED" ] || [ -z "$ostate" ]; then
        echo "gonogo race claimed by job $owner (state: ${ostate:-unknown}); self-cancelling $SLURM_JOB_ID"
        scancel "$SLURM_JOB_ID"
        sleep 10
        exit 0
    fi
    takeover=true
    echo "marker held by ended job $owner (state: $ostate); $SLURM_JOB_ID taking over"
fi
if [ "$takeover" = true ]; then
    echo "$SLURM_JOB_ID" > "$MARKER"
else
    if ! (set -o noclobber; echo "$SLURM_JOB_ID" > "$MARKER") 2>/dev/null; then
        echo "lost the marker claim race; self-cancelling $SLURM_JOB_ID"
        scancel "$SLURM_JOB_ID"
        sleep 10
        exit 0
    fi
fi

# pycocoevalcap's PTB tokenizer and METEOR write temp files into their own
# package directory, which sits inside the read-only overlay. Bind a writable
# copy of the package (extracted to shims/) over that path.
# SPICE's bundled CoreNLP 3.6 reflects into java.lang internals; the JDK 21 in
# the container blocks that by default. _JAVA_OPTIONS reaches every java
# subprocess (SPICE and METEOR) without modifying package code.
export _JAVA_OPTIONS="--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.math=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.text=ALL-UNNAMED"

export WANDB_MODE=disabled
export HF_HUB_OFFLINE=1
export TOKENIZERS_PARALLELISM=false

cd /scratch/$USER/BIGDATA/MindLLM

apptainer exec --nv --overlay /scratch/$USER/_ENVS/environment-bigdata.ext3:ro \
    --bind /scratch/$USER/BIGDATA/shims/pycocoevalcap:/ext3/miniforge3/envs/mindllm/lib/python3.10/site-packages/pycocoevalcap \
    /share/apps/images/cuda12.8.1-cudnn9.8.0-ubuntu24.04.2.sif \
    /bin/bash -c "source /ext3/env.sh && conda activate mindllm && python main.py \
        stage=test \
        hydra.job.chdir=False \
        data.task=coco-caption \
        +trainer.limit_test_batches=8 \
        checkpoint=/scratch/$USER/Big_Data/Data/models/MindLLM/mindllm-base.ckpt \
        model_id=/scratch/$USER/Big_Data/Data/models/vicuna-7b-v1.5"
