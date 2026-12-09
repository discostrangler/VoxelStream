"""Build a tiny synthetic store/ so the dockerized pipeline can be smoke-tested with dry-run workers.

Matches the on-disk formats of pipeline/prepare_scans.py so the validator, the dry-run worker and the
review app all read a well-formed catalog:
    store/scans/subject_1/test.npy   float32 [n_trials, n_voxels]
    store/manifest.parquet           sha256 = sha256 of that row's bytes
    store/items.parquet              (subject, split, sample, task, chat_idx)
    store/references.parquet         grading answers + question id (json)
    store/prompts.pkl                {task: {"subject_S-split-sample": [chat record, ...]}} (review app)
Run inside the image (repo mounted at /app):
    docker compose -f deploy/homelab/docker-compose.yml run --rm --no-deps worker \
        python deploy/homelab/seed_demo_store.py
Only for plumbing tests; the real pilot uses prepare_scans.py on the NSD data.
"""
import hashlib
import json
import os
import pickle
import stat

import numpy as np
import pandas as pd

ROOT = os.environ.get("NS_ROOT", "/app")
STORE = f"{ROOT}/store"
N, VOX = 48, 8192
TASKS = ["coco-caption", "coco-caption-previous", "coco-qa", "a-okvqa"]

# same wording as pipeline/uploads.py, with a stand-in question/choices for the display paths
TEMPLATES = {
    "coco-caption": "<fMRI>\nPlease describe the fMRI as simply as possible.",
    "coco-caption-previous": "<fMRI>\nPlease describe the fMRI the subject saw previously.",
    "coco-qa": "<fMRI>\nWhat is the subject looking at?\nAnswer the question with a short phrase.",
    "a-okvqa": "<fMRI>\nWhat is the subject looking at?\nMultiple Choices:\nA. a cat\nB. a dog\nC. a vase\nD. a lamp\n\n"
               "Answer with option's letter from the given choices and provide explanation for your choice.",
}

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

items, refs, prompts = [], [], {}
for i in range(N):
    for task in TASKS:
        key = f"subject_1-test-{i}"
        prompts.setdefault(task, {}).setdefault(key, [])
        for chat_idx in range(1 + (i % 2)):
            items.append({"subject": 1, "split": "test", "sample": str(i), "task": task, "chat_idx": chat_idx})
            refs.append({"subject": 1, "split": "test", "sample": str(i), "task": task, "chat_idx": chat_idx,
                         "question_id": None, "answers": json.dumps([f"[demo reference] {task} {i}"])})
            prompts[task][key].append({"chat": [{"role": "user", "content": TEMPLATES[task]},
                                                {"role": "assistant", "content": ""}],
                                       "answers": None, "from": task, "split": "test"})
pd.DataFrame(items).to_parquet(f"{STORE}/items.parquet", index=False)
pd.DataFrame(refs).to_parquet(f"{STORE}/references.parquet", index=False)
with open(f"{STORE}/prompts.pkl", "wb") as fh:
    pickle.dump(prompts, fh)

print(f"seeded {N} scans, {len(rows)} manifest rows, {len(items)} items, {len(refs)} references -> {STORE}")
