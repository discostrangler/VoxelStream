#!/bin/bash
#SBATCH -J ns_score
#SBATCH -c 8
#SBATCH --mem=28G
#SBATCH -t 01:00:00
#SBATCH -o bench/out/score_%j.log
# Re-score saved quality drafts (no GPU) with the full COCO set incl. METEOR + SPICE.
# A 10-per-task subset runs first; the full set only if that works.
set -euo pipefail
cd "${SLURM_SUBMIT_DIR:-.}"   # submit from the repository root
source hpc/env.sh
SRC=${SRC:-bench/out/h100}
SUB=bench/out/score_probe; mkdir -p $SUB
$PY_GEN -c "import pandas as pd; q=pd.read_parquet('$SRC/quality_items.parquet'); q.groupby('task').head(10).reset_index(drop=True).to_parquet('$SUB/quality_items.parquet')"
$PY_GEN bench/model_bench.py --out $SUB --parts score
$PY_GEN -c "import json; t=json.load(open('$SUB/quality.json'))['tasks']['coco-caption']; assert 'METEOR' in t and 'SPICE' in t, t.keys(); print('probe OK', t['SPICE']['real'], t['METEOR']['real'])"
cp $SRC/quality.json $SRC/quality_before_meteor_spice.json
$PY_GEN bench/model_bench.py --out $SRC --parts score
echo DONE
