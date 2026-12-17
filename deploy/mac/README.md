# VoxelStream — Mac MPS worker (Apple Silicon, Anushk's MacBook Pro)

The real MindLLM worker on Apple Silicon via **MPS**, joined over the tailnet to the homelab
control plane (`deploy/homelab/`): same Kafka, same topics, same scan catalog. The homelab runs
validation/orchestration/storage; this Mac turns `draft.jobs` into real drafts.

| piece | where |
|---|---|
| python 3.11 + torch/deps (uv) | `~/dev/bigdata-project-prod/.venv` |
| Vicuna-7B v1.5 (~13.5 GB) + `mindllm-base.ckpt` (~1.9 GB) | `data/models/` (symlinked as `MindLLM/data`) |
| NSD subject_1 voxels + roi masks + 4 task caches | `data/nsd0`, `data/roi`, `data/cache` |
| real store (scans npy + manifest/items/references + prompts.pkl) | `store/` |
| model knobs patch | `patches/mindllm-mps.patch` (applied on top of the other two) |

The MindLLM submodule carries three patches, in order:

```bash
git -C MindLLM apply ../patches/mindllm-generate_batched.patch \
                     ../patches/mindllm-memory-knobs.patch \
                     ../patches/mindllm-mps.patch
```

## First-time setup (already done on this machine)

```bash
bash deploy/mac/setup_env.sh       # uv + python 3.11 + deps   (log: .setup/setup.log)
bash deploy/mac/download_data.sh   # HF downloads (~20 GB)     (log: .setup/downloads.log)
bash deploy/mac/prepare_store.sh   # real store for subject 1  (scans, manifest/items, prompts.pkl)
```

## Sanity check: the model alone on MPS

```bash
cd MindLLM
NS_DEVICE=mps PYTORCH_ENABLE_MPS_FALLBACK=1 NS_SKIP_SCORING_METRICS=1 \
  ../.venv/bin/python ../scripts/smoke_test.py --n 3 --out ../outputs/smoke-mac
```

## Run the worker

```bash
nohup caffeinate -is bash deploy/mac/run_worker.sh > .setup/worker.log 2>&1 &
tail -f .setup/worker.log    # "ready" line carries gpu:"mps" and load_seconds
```

## Drive it end to end

```bash
# 1) Mac: push the real catalog back (validator/lake read the store), then restart the validator
#    (Spark jobs load the catalog once at start)
rsync -az --delete store/ pxndey@100.114.195.10:/storage/pxndey/srv/neurostream/store/
ssh pxndey@100.114.195.10 'cd srv/neurostream && docker compose -f deploy/homelab/docker-compose.yml restart validator'

# 2) homelab: reel in real NSD studies (subject 1) and watch them complete
cd /storage/pxndey/srv/neurostream
docker compose -f deploy/homelab/docker-compose.yml run --rm tools \
    python pipeline/replay.py --topic uploads --subjects 1 --count 20 --rate 1 --log /app/runs/mac.jsonl
docker compose -f deploy/homelab/docker-compose.yml run --rm tools python events/accounting.py \
    --log /app/runs/mac.jsonl --wait 1800 --out /app/runs/mac-accounting.json
```

The homelab's default stack has no CPU worker — the Mac is the only consumer of `draft.jobs`.
If you enabled the smoke-test worker (`--profile demo worker-dry-run`), stop it first.

## Live demo (one real scan)

`deploy/mac/make_demo_scan.py` stages `demo/mac_live/` (git-ignored): `sample000001306.npy` — a real
NSD test scan of a surfer under a wave — plus its meta/references and a one-row `items.parquet`.

Model alone, on the Mac:

```bash
cd MindLLM
NS_DEVICE=mps PYTORCH_ENABLE_MPS_FALLBACK=1 NS_SKIP_SCORING_METRICS=1 \
  ../.venv/bin/python ../deploy/mac/demo_one_scan.py --sample sample000001306
```

Through the pipeline (homelab replay → Mac worker → review app):

```bash
# homelab
docker compose -f deploy/homelab/docker-compose.yml run --rm tools \
    python pipeline/replay.py --topic uploads --items /app/demo/mac_live/items.parquet --log /app/runs/live.jsonl
```

## Review-app uploads straight from the UI

The review app's **New study** form takes a real `.npy` (or CSV) of one subject's voxels (15,724 for
subject 1; `demo/mac_live/sample000001306.npy` works) plus a draft type, validates it, and sends it
down the same `uploads` topic. Uploaded studies are always parked for review.

Uploads are written on the homelab but served from the Mac, so run the relay on the homelab:

```bash
nohup bash deploy/mac/sync_uploads.sh > /tmp/neurostream-uploads-sync.log 2>&1 &
```

## Survives a reboot

- The worker auto-starts at login via `~/Library/LaunchAgents/com.neurostream.worker.plist`
  (wraps `deploy/mac/run_worker.sh` in `caffeinate`, restarts on crash, logs to `.setup/worker.log`).
- **FileVault is on**: nothing (ssh, tailscale) runs until someone unlocks the Mac at the boot screen once.
- Tailscale: system LaunchDaemon `homebrew.mxcl.tailscale` — comes back on boot; if it ever doesn't,
  `sudo brew services start tailscale` on the Mac puts it back.
- Homelab side needs nothing: containers auto-restart, `draft.jobs` keeps any queued studies, the
  uploads relay retries until the Mac is reachable again.

## Env knobs (worker shell)

| var | default | meaning |
|---|---|---|
| `NS_DEVICE` | `cuda` | set `mps` on the Mac |
| `PYTORCH_ENABLE_MPS_FALLBACK` | — | set `1`: ops MPS lacks run on CPU instead of crashing |
| `NS_SKIP_SCORING_METRICS` | — | set `1`: don't build SPICE/METEOR (jar downloads / Java) |
| `NS_PT_DTYPE` | `bfloat16` | try `float16` if bf16 misbehaves on MPS |
| `NS_ATTN_IMPL` | auto (sdpa here) | `eager` as an escape hatch |
| `NS_PT_DEVICE_MAP` | `auto` on CUDA, `cpu` otherwise | CPU-first load; the worker then moves the model to MPS param by param |
| `NS_KV_CACHE` | — | CUDA-only; ignored on MPS (prints a note) |
| `KAFKA_BOOTSTRAP` | — | `100.114.195.10:29092` (tailnet) |

## Notes

- 24 GB unified memory: the model is ~14 GB bf16; keep other apps light while the worker runs.
- First load takes minutes (safetensors from disk, then the move to MPS); subsequent
  `ready` in the log means it is consuming `draft.jobs`.
- Draft speed is memory-bandwidth bound on MPS — expect seconds per draft, not the H100 numbers.
- The homelab Kafka EXTERNAL listener is bound to `100.114.195.10:29092` (tailscale IP), so only
  the tailnet can reach it.
