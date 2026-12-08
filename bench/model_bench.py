"""GPU benchmark of the model on its own (no Kafka, no Spark). One model load, three parts:

  parity     MindLLM's own generate() vs the pipeline's batched path at batch size 1 -> must match exactly
  batching   drafts/s, latency, GPU memory and agreement with the batch-1 drafts at batch 1..64
  quality    8 subjects x 4 tasks x --n items: the real scan vs another trial's scan of the same subject
             (the proposal's wrong-study control), per-item scores, paired bootstrap CI of (real - wrong)

Outputs in --out: parity.json, batching.csv, quality_items.parquet (also the standalone drafts the
pipeline run is compared against), quality.json.

    python bench/model_bench.py --out bench/out/h100 [--n 50] [--parts parity batching quality]
"""
import argparse
import json
import os
import sys
import time

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path[:0] = [f"{ROOT}/pipeline", f"{ROOT}/scripts"]
from common import ITEMS, REFERENCES, TASKS  # noqa: E402
from generator import Model, ScanStore  # noqa: E402

BATCHES = [1, 2, 4, 8, 16, 32, 64]


def items_for(n, subjects, tasks, seed=0):
    it = pd.read_parquet(ITEMS)
    it = it[it.subject.isin(subjects) & it.task.isin(tasks)]
    return (it.groupby(["subject", "task"], group_keys=False)
            .apply(lambda g: g.sample(n=min(n, len(g)), random_state=seed)).reset_index(drop=True))


def reqs(df, store):
    rows = df.to_dict("records")
    return [(r, store.get(r["subject"], r["split"], r["sample"])) for r in rows]


def timed(model, batch):
    t = time.time()
    out = model.generate(batch)
    return out, time.time() - t


def part_parity(model, store, out, k=64):
    from lightning.pytorch.utilities import move_data_to_device
    df = items_for(k // 32 + 1, range(1, 9), TASKS).sample(n=k, random_state=1)
    same = []
    for rv in reqs(df, store):
        b = move_data_to_device(model.prompter.batch([rv]), model.device)
        with model.torch.no_grad():
            ref = model.model.generate(**b)  # MindLLM's original per-item loop
        ref = model.model.tokenizer.batch_decode(ref, skip_special_tokens=True)[0].strip()
        mine = model.generate([rv])[0]
        same.append(ref == mine)
    res = {"n": len(same), "identical": int(sum(same)), "identical_frac": float(np.mean(same))}
    json.dump(res, open(f"{out}/parity.json", "w"), indent=2)
    print("parity", res, flush=True)


def part_batching(model, store, out, pool=128):
    """Requests of one subject, task mix as in the catalogue (what a busy single-subject queue looks like)."""
    it = pd.read_parquet(ITEMS)
    df = it[it.subject == 1].sample(n=pool, random_state=2)
    rv = reqs(df, store)
    timed(model, rv[:4])  # warm-up
    base, rows = None, []
    for bs in BATCHES:
        model.torch.cuda.reset_peak_memory_stats()
        drafts, lat = [], []
        t0 = time.time()
        for i in range(0, pool, bs):
            d, s = timed(model, rv[i:i + bs])
            drafts += d
            lat.append(s)
        wall = time.time() - t0
        base = drafts if bs == 1 else base
        agree = float(np.mean([a == b for a, b in zip(drafts, base)]))
        rows.append({"batch_size": bs, "drafts": pool, "wall_s": wall, "drafts_per_s": pool / wall,
                     "batch_latency_p50_s": float(np.median(lat)), "batch_latency_max_s": float(np.max(lat)),
                     "peak_gpu_GiB": model.torch.cuda.max_memory_allocated() / 2**30,
                     "identical_to_batch1": agree})
        print("batching", rows[-1], flush=True)
    pd.DataFrame(rows).to_csv(f"{out}/batching.csv", index=False)


FULL_METRICS = False
COCOEVAL_SHIM = os.environ.get("COCOEVAL_SHIM", "")


def writable_pycocoevalcap():
    """PTBTokenizer, METEOR and SPICE write temp files next to their own jars, and the shared env is
    read-only for us: import a writable copy instead. The source is $COCOEVAL_SHIM when set (the
    package plus the Stanford CoreNLP jars SPICE would otherwise download), else the installed package
    without METEOR/SPICE. Returns True when METEOR and SPICE are available."""
    import importlib.util
    import shutil
    dst = f"{HERE}/_vendor/pycocoevalcap"
    full = os.path.exists(f"{COCOEVAL_SHIM}/spice/lib")
    if os.path.exists(dst) and full and not os.path.exists(f"{dst}/spice"):
        shutil.rmtree(dst)  # an older copy made without METEOR/SPICE
    if not os.path.exists(dst):
        if full:
            shutil.copytree(COCOEVAL_SHIM, dst, ignore=shutil.ignore_patterns("__pycache__", "tmp", "cache"))
        else:
            src = list(importlib.util.find_spec("pycocoevalcap").submodule_search_locations)[0]  # namespace package
            shutil.copytree(src, dst, ignore=shutil.ignore_patterns("spice", "meteor", "__pycache__"))
    # SPICE's CoreNLP 3.6 reflects into java internals that JDK 17+ closes (from the go/no-go recipe)
    os.environ.setdefault("_JAVA_OPTIONS", " ".join(f"--add-opens=java.base/java.{m}=ALL-UNNAMED" for m in
                                                    ["lang", "math", "util", "util.concurrent", "net", "text"]))
    sys.path.insert(0, f"{HERE}/_vendor")
    for m in [m for m in sys.modules if m == "pycocoevalcap" or m.startswith("pycocoevalcap.")]:
        del sys.modules[m]  # MindLLM's src.metrics already imported the read-only copy
    return os.path.exists(f"{dst}/spice")


def per_item_scores(task, preds, refs):
    """Per-item scores so real and wrong-study can be compared pairwise."""
    if task.startswith("coco-caption"):
        from pycocoevalcap.bleu.bleu import Bleu
        from pycocoevalcap.cider.cider import Cider
        from pycocoevalcap.rouge.rouge import Rouge
        from pycocoevalcap.tokenizer.ptbtokenizer import PTBTokenizer
        tok = PTBTokenizer()
        gts = tok.tokenize({i: [{"caption": r} for r in rs] for i, rs in enumerate(refs)})
        res = tok.tokenize({i: [{"caption": p}] for i, p in enumerate(preds)})
        _, bleu = Bleu(4).compute_score(gts, res)
        _, rouge = Rouge().compute_score(gts, res)
        _, cider = Cider().compute_score(gts, res)
        out = {"CIDEr": np.asarray(cider, float), "BLEU-4": np.asarray(bleu[3], float), "ROUGE-L": np.asarray(rouge, float)}
        if FULL_METRICS:
            from pycocoevalcap.meteor.meteor import Meteor
            from pycocoevalcap.spice.spice import Spice
            _, meteor = Meteor().compute_score(gts, res)
            _, spice = Spice().compute_score(gts, res)
            out["METEOR"] = np.asarray(meteor, float)
            out["SPICE"] = np.asarray([d["All"]["f"] for d in spice], float)
        return out
    from smoke_test import norm
    if task == "a-okvqa":  # multiple choice: the chosen letter
        hit = [norm(p)[:1] == norm(r[0])[:1] for p, r in zip(preds, refs)]
    else:
        hit = [norm(p) in {norm(x) for x in r} for p, r in zip(preds, refs)]
    return {"accuracy": np.asarray(hit, float)}


def boot_ci(x, n=4000, seed=0):
    x = np.asarray(x, float)
    m = np.random.default_rng(seed).choice(x, (n, len(x))).mean(1)
    return [float(np.quantile(m, .025)), float(np.quantile(m, .975))]


def part_quality(model, store, out, n, batch):
    df = items_for(n, range(1, 9), TASKS)
    ref = pd.read_parquet(REFERENCES)
    df = df.merge(ref[["subject", "split", "sample", "task", "chat_idx", "answers"]], how="left")
    rows = []
    for (subj, task), g in df.groupby(["subject", "task"]):
        rv = reqs(g, store)
        wrong = [(r, rv[(i + 1) % len(rv)][1]) for i, (r, _) in enumerate(rv)]  # another trial, same subject
        real_d, wrong_d, secs = [], [], 0.0
        for i in range(0, len(rv), batch):
            d, s = timed(model, rv[i:i + batch]); real_d += d; secs += s
            wrong_d += model.generate(wrong[i:i + batch])
        g = g.assign(pred=real_d, pred_wrong=wrong_d, gen_s=secs / len(rv))
        rows.append(g)
        print("quality", subj, task, len(g), flush=True)
    q = pd.concat(rows, ignore_index=True)
    q.to_parquet(f"{out}/quality_items.parquet", index=False)  # GPU work saved before scoring
    score_quality(q, out, n, batch)


def score_quality(q, out, n, batch):
    global FULL_METRICS
    FULL_METRICS = writable_pycocoevalcap()
    summary = {"n_per_subject_task": n, "batch_size": batch, "tasks": {}}
    for task, g in q.groupby("task"):
        refs = [(lambda a: a if isinstance(a, list) else [a])(json.loads(a)) for a in g.answers]
        real, wrong = per_item_scores(task, list(g.pred), refs), per_item_scores(task, list(g.pred_wrong), refs)
        t = {"n": len(g)}
        for k in real:
            q.loc[g.index, k], q.loc[g.index, k + "_wrong"] = real[k], wrong[k]
            d = real[k] - wrong[k]
            t[k] = {"real": float(real[k].mean()), "wrong_study": float(wrong[k].mean()),
                    "diff": float(d.mean()), "diff_95ci": boot_ci(d),
                    "per_subject_real": {int(s): float(real[k][(g.subject == s).values].mean()) for s in sorted(g.subject.unique())},
                    "per_subject_wrong": {int(s): float(wrong[k][(g.subject == s).values].mean()) for s in sorted(g.subject.unique())}}
        t["identical_draft_real_vs_wrong"] = float((g.pred == g.pred_wrong).mean())
        summary["tasks"][task] = t
        print(task, json.dumps({k: v for k, v in t.items() if not isinstance(v, dict)}),
              {k: (v["real"], v["wrong_study"], v["diff_95ci"]) for k, v in t.items() if isinstance(v, dict)}, flush=True)
    q.to_parquet(f"{out}/quality_items.parquet", index=False)
    json.dump(summary, open(f"{out}/quality.json", "w"), indent=2)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--n", type=int, default=50)
    ap.add_argument("--quality-batch", type=int, default=1)
    ap.add_argument("--parts", nargs="+", default=["parity", "batching", "quality"],
                    help="also: score (re-score saved quality_items.parquet, no GPU)")
    args = ap.parse_args()
    out = os.path.abspath(args.out)
    os.makedirs(out, exist_ok=True)
    if args.parts == ["score"]:
        os.chdir(f"{ROOT}/MindLLM"); sys.path.insert(0, f"{ROOT}/MindLLM")  # smoke_test.norm imports MindLLM code
        return score_quality(pd.read_parquet(f"{out}/quality_items.parquet"), out, args.n, args.quality_batch)
    store = ScanStore()
    t = time.time()
    model = Model(list(range(1, 9)))  # chdir's into MindLLM
    info = {"gpu": model.gpu, "load_s": time.time() - t}
    print(info, flush=True)
    json.dump(info, open(f"{out}/info.json", "w"))
    if "parity" in args.parts:
        part_parity(model, store, out)
    if "batching" in args.parts:
        part_batching(model, store, out)
    if "quality" in args.parts:
        part_quality(model, store, out, args.n, args.quality_batch)
    print("DONE", flush=True)


if __name__ == "__main__":
    main()
