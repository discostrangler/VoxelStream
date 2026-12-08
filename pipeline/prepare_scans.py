"""Data preparation: package NSD scans into immutable, checksummed files + build the item catalog.

For each subject and split:
  store/scans/subject_{s}/{split}.npy   float32 [n_trials, n_voxels]  (what the model consumes)
  store/manifest.parquet                one row per scan, with a sha256 of that row's bytes
Then, using MindLLM's own dataset code so prompts match the standalone model exactly:
  store/items.parquet                   one row per servable (subject, split, sample, task, chat_idx)
  store/references.parquet              the reference answers for each item (grading only)

Files are written once and made read-only. Run from anywhere with the mindllm env:
    python pipeline/prepare_scans.py --subjects 1 2 3 4 5 6 7 8
"""
import argparse
import hashlib
import json
import os
import stat
import sys
import time

import h5py
import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import ITEMS, MANIFEST, MINDLLM, REFERENCES, SCANS, STORE, TASKS  # noqa: E402

SPLITS = ["test"]  # pilot replays the held-out test trials (they have references for grading)


def make_readonly(path):
    os.chmod(path, stat.S_IRUSR | stat.S_IRGRP | stat.S_IROTH)


def pack_subject(subj, split):
    out_dir = f"{SCANS}/subject_{subj}"
    os.makedirs(out_dir, exist_ok=True)
    out = f"{out_dir}/{split}.npy"
    with h5py.File(f"{MINDLLM}/data/nsd0/subject_{subj}.h5", "r") as f:
        grp = f[split]
        keys = sorted(grp.keys())
        n_vox = grp[keys[0]]["visual_voxels"].shape[0]
        if os.path.exists(out):
            os.chmod(out, stat.S_IRUSR | stat.S_IWUSR)
        arr = np.lib.format.open_memmap(out, mode="w+", dtype=np.float32, shape=(len(keys), n_vox))
        rows = []
        for i, k in enumerate(keys):
            s = grp[k]
            v = s["visual_voxels"][()].astype(np.float32)
            arr[i] = v
            rows.append({
                "subject": subj, "split": split, "sample": k, "row": i, "n_voxels": n_vox,
                "coco_id": int(s["coco_id"][()]), "prev_coco_id": int(s["prev_coco_id"][()]),
                "sha256": hashlib.sha256(v.tobytes()).hexdigest(),
                "path": out,
            })
        arr.flush()
        del arr
    make_readonly(out)
    return rows


def build_items(subjects):
    """Enumerate request items exactly as MindLLM's test dataloader does (group_by_coco=False)."""
    os.chdir(MINDLLM)
    sys.path.insert(0, MINDLLM)
    from src.dataset import create_tokenizer, fMRIInstructionDataModule

    tok = create_tokenizer("data/models/vicuna-7b-v1.5")
    items, refs = [], []
    for task in TASKS:
        t = time.time()
        dm = fMRIInstructionDataModule(tokenizer=tok, task=task, subjects=subjects,
                                       group_by_coco=False, num_workers=0, batch_size=1)
        dm.setup("test")
        for ds in dm.test_data:
            for subj_name, sample, ikey, chat_idx in ds._get_keys(by="sample"):
                chat = ds.instruction_dataset[ikey][chat_idx]
                subj = int(subj_name.split("_")[1])
                items.append({"subject": subj, "split": "test", "sample": sample, "task": task,
                              "chat_idx": chat_idx, "source": ds.source})
                refs.append({"subject": subj, "split": "test", "sample": sample, "task": task,
                             "chat_idx": chat_idx,
                             "question_id": None if chat.get("question_id") is None else str(chat.get("question_id")),
                             "answers": json.dumps(chat.get("answers"))})
        print(f"  items {task}: {sum(1 for i in items if i['task'] == task)} ({time.time() - t:.0f}s)", flush=True)
    return pd.DataFrame(items), pd.DataFrame(refs)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--subjects", type=int, nargs="+", default=list(range(1, 9)))
    args = ap.parse_args()
    os.makedirs(STORE, exist_ok=True)

    rows = []
    for subj in args.subjects:
        for split in SPLITS:
            t = time.time()
            r = pack_subject(subj, split)
            rows += r
            print(f"subject {subj} {split}: {len(r)} scans x {r[0]['n_voxels']} voxels ({time.time() - t:.0f}s)", flush=True)
    manifest = pd.DataFrame(rows)

    items, refs = build_items(args.subjects)
    # every item must point at a packaged scan
    missing = items.merge(manifest[["subject", "split", "sample"]], how="left", indicator=True)
    assert (missing["_merge"] == "both").all(), "catalog item without a packaged scan"
    # one dataset source per task, so the generator can map task -> dataset unambiguously
    assert items.groupby("task")["source"].nunique().max() == 1, items.groupby("task")["source"].unique()

    for df, path in [(manifest, MANIFEST), (items, ITEMS), (refs, REFERENCES)]:
        if os.path.exists(path):
            os.chmod(path, stat.S_IRUSR | stat.S_IWUSR)
        df.to_parquet(path, index=False)
        make_readonly(path)
    print(f"manifest {len(manifest)} scans, items {len(items)}, references {len(refs)}")
    print(items.groupby(["task"]).size().to_string())


if __name__ == "__main__":
    main()
