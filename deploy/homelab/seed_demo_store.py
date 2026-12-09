"""Build a tiny synthetic store/ so the dockerized pipeline can be smoke-tested with dry-run workers.

Matches the on-disk formats of pipeline/prepare_scans.py exactly:
    store/scans/subject_1/test.npy   float32 [n_trials, n_voxels]
    store/manifest.parquet           sha256 = sha256 of that row's bytes
    store/items.parquet              (subject, split, sample, task, chat_idx)
Run inside the image (repo mounted at /app):
    docker compose -f deploy/homelab/docker-compose.yml run --rm --no-deps worker \
        python deploy/homelab/seed_demo_store.py
Only for plumbing tests; the real pilot uses prepare_scans.py on the NSD data.
"""
import hashlib
import os
import stat

import numpy as np
import pandas as pd

ROOT = os.environ.get("NS_ROOT", "/app")
STORE = f"{ROOT}/store"
N, VOX = 48, 8192
TASKS = ["coco-caption", "coco-caption-previous", "coco-qa", "a-okvqa"]

rng = np.random.default_rng(0)
os.makedirs(f"{STORE}/scans/subject_1", exist_ok=True)
os.makedirs(f"{ROOT}/runs", exist_ok=True)
os.makedirs(f"{ROOT}/lake_events", exist_ok=True)

out = f"{STORE}/scans/subject_1/test.npy"
arr = np.lib.format.open_memmap(out, mode="w+", dtype=np.float32, shape=(N, VOX))
rows = []
for i in range(N):
    v = rng.normal(size=VOX).astype(np.float32)
    arr[i] = v
    rows.append({"subject": 1, "split": "test", "sample": str(i), "row": i, "n_voxels": VOX,
                 "coco_id": 1000 + i, "prev_coco_id": 999 + i,
                 "sha256": hashlib.sha256(v.tobytes()).hexdigest(), "path": out})
arr.flush()
del arr
os.chmod(out, stat.S_IRUSR | stat.S_IRGRP | stat.S_IROTH)
pd.DataFrame(rows).to_parquet(f"{STORE}/manifest.parquet", index=False)

items = []
for i in range(N):
    for task in TASKS:
        for chat_idx in range(1 + (i % 2)):
            items.append({"subject": 1, "split": "test", "sample": str(i), "task": task, "chat_idx": chat_idx})
pd.DataFrame(items).to_parquet(f"{STORE}/items.parquet", index=False)

print(f"seeded {N} scans, {len(rows)} manifest rows, {len(items)} items -> {STORE}")
