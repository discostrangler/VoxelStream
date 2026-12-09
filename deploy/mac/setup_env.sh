#!/bin/bash
# NeuroStream on the Mac (M4 Pro / MPS): uv + Python 3.11 + venv + deps.
# Run:  nohup bash deploy/mac/setup_env.sh >/dev/null 2>&1 &
ROOT="$HOME/dev/bigdata-project-prod"
set -euo pipefail
mkdir -p "$ROOT/.setup"
exec >>"$ROOT/.setup/setup.log" 2>&1
echo "== setup start $(date) =="
export PATH="$HOME/.local/bin:$PATH"

echo "== step 1: uv =="
if ! command -v uv >/dev/null 2>&1; then
  curl -LsSf https://astral.sh/uv/install.sh | sh
  export PATH="$HOME/.local/bin:$PATH"
fi
uv --version

echo "== step 2: hf cli (isolated), then kick data downloads in the background =="
uv tool install "huggingface_hub==0.24.6" || true
if command -v huggingface-cli >/dev/null 2>&1; then
  nohup caffeinate -is bash "$ROOT/deploy/mac/download_data.sh" >"$ROOT/.setup/downloads.log" 2>&1 &
  echo "downloads kicked"
else
  echo "WARN: no huggingface-cli; run deploy/mac/download_data.sh manually later"
fi

echo "== step 3: python 3.11 + venv =="
uv python install 3.11
uv venv --python 3.11 "$ROOT/.venv"

echo "== step 4: deps =="
export VIRTUAL_ENV="$ROOT/.venv"
uv pip install \
  torch torchvision \
  transformers==4.44.2 \
  lightning==2.5.0.post0 \
  peft==0.12.0 \
  accelerate \
  hydra-core omegaconf \
  torchmetrics==1.4.1 \
  numpy==1.26.4 pandas==2.2.2 pyarrow \
  safetensors sentencepiece protobuf \
  h5py scipy==1.14.1 scikit-learn \
  datasets==2.21.0 huggingface_hub==0.24.6 \
  confluent-kafka \
  random-fourier-features-pytorch \
  textdistance pillow tqdm \
  nibabel==5.2.1 \
  pycocoevalcap

echo "== check imports =="
"$ROOT/.venv/bin/python" - <<'PYEOF'
import torch, transformers, lightning, peft, numpy
print("torch", torch.__version__, "| mps available:", torch.backends.mps.is_available())
print("transformers", transformers.__version__, "| lightning", lightning.__version__, "| numpy", numpy.__version__)
PYEOF
echo "SETUP OK $(date)"
