"""Stage one real scan for the live demo: demo/mac_live/<sample>.npy + meta + a one-row items.parquet.

    .venv/bin/python deploy/mac/make_demo_scan.py [--sample sample000001306] [--task coco-caption]

Run anywhere with the real store (the Mac). Reads store/{items,manifest,references}.parquet and
writes demo/mac_live/ (git-ignored — NSD data is not redistributed). Default is a subject-1 test
trial of a surfer under a wave, a classic NSD demo image.
"""
import argparse
import json
import os

import numpy as np
import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.chdir(ROOT)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--subject", type=int, default=1)
    ap.add_argument("--sample", default="sample000001306")
    ap.add_argument("--task", default="coco-caption")
    args = ap.parse_args()

    items = pd.read_parquet("store/items.parquet")
    rows = items[(items["subject"] == args.subject) & (items["sample"] == args.sample) & (items["task"] == args.task)]
    assert len(rows), "sample not in items catalog"
    chat_idx = int(rows.chat_idx.min())
    print(rows.to_string())

    man = pd.read_parquet("store/manifest.parquet")
    m = man[(man["subject"] == args.subject) & (man["sample"] == args.sample)].iloc[0]
    arr = np.load(m["path"], mmap_mode="r")
    v = np.array(arr[int(m["row"])], dtype=np.float32)

    os.makedirs("demo/mac_live", exist_ok=True)
    np.save(f"demo/mac_live/{args.sample}.npy", v)

    refs = pd.read_parquet("store/references.parquet")
    r = refs[(refs["subject"] == args.subject) & (refs["sample"] == args.sample) & (refs["task"] == args.task)].iloc[0]
    meta = {"subject": args.subject, "split": "test", "sample": args.sample, "task": args.task,
            "chat_idx": chat_idx, "coco_id": int(m["coco_id"]), "sha256": m["sha256"],
            "n_voxels": int(m["n_voxels"]), "voxel_mean": float(v.mean()),
            "references": json.loads(r["answers"])}
    json.dump(meta, open(f"demo/mac_live/{args.sample}.json", "w"), indent=2)

    one = rows[["subject", "split", "sample", "task", "chat_idx"]].head(1)
    one.to_parquet("demo/mac_live/items.parquet", index=False)

    print(json.dumps({k: meta[k] for k in ("subject", "sample", "task", "chat_idx", "n_voxels", "voxel_mean")}, indent=2))
    print("references:", meta["references"][:3] if isinstance(meta["references"], list) else meta["references"])
    print("wrote:", sorted(os.listdir("demo/mac_live")))


if __name__ == "__main__":
    main()
