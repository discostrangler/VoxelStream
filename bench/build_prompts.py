"""One-off, CPU: save the MindLLM chat record of every servable item to store/prompts.pkl, so a GPU worker
starts in about a minute instead of 12, then check that Prompter (from the file) builds exactly the same
model inputs as DatasetPrompter (MindLLM's own dataset code) on --check items, real scans, batched by subject.

    python bench/build_prompts.py                       # build (saved first) + check
    python bench/build_prompts.py --tasks a-okvqa --subjects 1 --out /tmp/p.pkl --check 40   # small test
"""
import argparse
from collections.abc import Mapping
import os
import pickle
import sys
import time

import numpy as np
import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, f"{ROOT}/pipeline")
import common  # noqa: E402
import generator as G  # noqa: E402


def same(a, b):
    import torch
    if isinstance(a, torch.Tensor):
        return isinstance(b, torch.Tensor) and a.shape == b.shape and a.dtype == b.dtype and torch.equal(a, b)
    if isinstance(a, np.ndarray):
        return isinstance(b, np.ndarray) and np.array_equal(a, b)
    if isinstance(a, Mapping):  # BatchEncoding is a Mapping, not a dict
        return isinstance(b, Mapping) and set(a.keys()) == set(b.keys()) and all(same(a[k], b[k]) for k in a)
    if isinstance(a, (list, tuple)):
        return isinstance(b, (list, tuple)) and len(a) == len(b) and all(same(x, y) for x, y in zip(a, b))
    return a == b


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tasks", nargs="+", default=common.TASKS)
    ap.add_argument("--subjects", type=int, nargs="+", default=list(range(1, 9)))
    ap.add_argument("--out", default=common.PROMPTS)
    ap.add_argument("--check", type=int, default=1000)
    args = ap.parse_args()
    os.chdir(common.MINDLLM); sys.path.insert(0, common.MINDLLM)
    from src.dataset import create_tokenizer
    tok = create_tokenizer("data/models/vicuna-7b-v1.5")

    t = time.time()
    slow = G.DatasetPrompter(tok, args.subjects, tasks=args.tasks)
    print(f"DatasetPrompter built in {time.time() - t:.0f}s", flush=True)
    items = pd.read_parquet(common.ITEMS)
    items = items[items.task.isin(args.tasks) & items.subject.isin(args.subjects)]
    chats = {task: {} for task in common.TASKS}
    for r in items.itertuples():
        ikey = f"subject_{r.subject}-{r.split}-{r.sample}"
        chats[r.task].setdefault(ikey, {})[int(r.chat_idx)] = slow.ds[r.task].instruction_dataset[ikey][int(r.chat_idx)]
    tmp = args.out + ".tmp"
    with open(tmp, "wb") as f:
        pickle.dump(chats, f, protocol=pickle.HIGHEST_PROTOCOL)
    os.replace(tmp, args.out)
    print(f"saved {len(items)} chat records to {args.out} ({os.path.getsize(args.out) / 2**20:.0f} MB)", flush=True)

    G.PROMPTS = args.out
    t = time.time()
    fast = G.Prompter(tok)
    print(f"Prompter loaded in {time.time() - t:.1f}s", flush=True)
    store = G.ScanStore()
    pick = items.sample(n=min(args.check, len(items)), random_state=0)
    n_same = n = 0
    for _, g in pick.groupby("subject"):
        rows = g.to_dict("records")
        for i in range(0, len(rows), 8):  # batches of up to 8, mixed tasks: exercises padding too
            rv = [(r, store.get(r["subject"], r["split"], r["sample"])) for r in rows[i:i + 8]]
            ok = same(slow.batch(rv), fast.batch(rv))
            n_same += ok; n += 1
            if not ok:
                print("MISMATCH", [(r["task"], r["sample"], r["chat_idx"]) for r, _ in rv], flush=True)
    print(f"CHECK {n_same}/{n} batches identical ({len(pick)} items)", flush=True)
    sys.exit(0 if n_same == n else 1)


if __name__ == "__main__":
    main()
