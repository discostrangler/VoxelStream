# Cluster-specific settings, sourced by every script and sbatch file. Override any of them in your
# environment (e.g. PY_GEN=~/envs/mindllm/bin/python sbatch ...) or in hpc/env.local.sh (git-ignored);
# nothing else in the repo names a path. Environments: envs/*.yml.
NS_ROOT=${NS_ROOT:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}
[ -f "$NS_ROOT/hpc/env.local.sh" ] && source "$NS_ROOT/hpc/env.local.sh"
PY_GEN=${PY_GEN:-python}  # torch, MindLLM, confluent-kafka
PY_SPARK=${PY_SPARK:-python}  # Spark 4, delta-spark, deltalake
export NS_ROOT PY_GEN PY_SPARK
export NS_LAKE=${NS_LAKE:-$NS_ROOT/lake_events}
export KAFKA_PORT=${KAFKA_PORT:-29092} KAFKA_CONTROLLER_PORT=${KAFKA_CONTROLLER_PORT:-29093}
export WANDB_MODE=disabled HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 TOKENIZERS_PARALLELISM=false
module load openjdk/21.0.3 2>/dev/null || command -v java >/dev/null || echo "hpc/env.sh: no Java 21 found" >&2
# Optional generation memory knobs (off by default so the published runs reproduce; see docs/RESULTS.md §6):
#   NS_ENCODER_CHUNK=8   fMRI encoder in micro-batches of 8
#   NS_LAST_LOGITS=1     prefill logits for the last position only (identical drafts)
#   NS_KV_CACHE=nested4  quantized KV cache (needs hiq-serve on $HIQ_SERVE; slower, see §6)
#   PYTORCH_CUDA_ALLOC_CONF=expandable_segments:True   less fragmentation at large batch sizes
