#!/bin/bash
# Real store for subject 1 on the Mac: scans + manifest/items/references, then prompts.pkl.
set -euo pipefail
ROOT="$HOME/dev/bigdata-project-prod"
cd "$ROOT"
PY="$ROOT/.venv/bin/python"

"$PY" pipeline/prepare_scans.py --subjects 1
"$PY" bench/build_prompts.py --subjects 1

echo "store ready:"
ls -la store/
