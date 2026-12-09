#!/bin/bash
# Data for NeuroStream on the Mac: Vicuna-7B, the MindLLM checkpoint, and the NSD subset
# (subject_1 voxels + roi masks + the four task caches) from the two official HF repos.
# Logs to ~/dev/bigdata-project-prod/.setup/downloads.log
ROOT="$HOME/dev/bigdata-project-prod"
set -euo pipefail
export PATH="$HOME/.local/bin:$PATH"
cd "$ROOT"

for _ in $(seq 1 60); do command -v huggingface-cli >/dev/null 2>&1 && break; sleep 5; done
command -v huggingface-cli >/dev/null || { echo "huggingface-cli missing"; exit 1; }

echo "== downloads start $(date) =="
huggingface-cli download lmsys/vicuna-7b-v1.5 \
  --local-dir data/models/vicuna-7b-v1.5

huggingface-cli download BoltzmachineQ/MindLLM \
  --local-dir data/models/MindLLM

huggingface-cli download BoltzmachineQ/brain-instruction-tuning --repo-type dataset --local-dir data \
  --include "nsd0/subject_1.h5" \
            "roi/*/*" "roi/*" \
            "cache/coco-caption.json" \
            "cache/coco-caption-previous.json" \
            "cache/coco-qa.json" \
            "cache/a-okvqa.json" \
            "COCO_73k_subj_indices.hdf5" \
            "nsd_stim_info_merged.csv"

# repo convention: data/ is symlinked as MindLLM/data
for _ in $(seq 1 60); do [ -d "$ROOT/MindLLM" ] && break; sleep 10; done
if [ -e "$ROOT/MindLLM/data" ] && [ ! -L "$ROOT/MindLLM/data" ]; then rm -rf "$ROOT/MindLLM/data"; fi
ln -sfn "$ROOT/data" "$ROOT/MindLLM/data"

echo "== downloads done $(date) =="
du -sh data/models/vicuna-7b-v1.5 data/models/MindLLM data/nsd0 data/cache 2>/dev/null
