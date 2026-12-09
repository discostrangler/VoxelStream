"""GPU eval of the nested-codebook KV-cache (pipeline/kvquant.py) in MindLLM's batched generation.

Part 1, quality (batch 32, greedy, max 128 new tokens), subject-1 test requests:
    768 coco-caption + 512 coco-qa + 256 a-okvqa = 1,536 requests per cache spec
    captions: BLEU-4 / ROUGE-L / CIDEr; QA: accuracy; plus exact-match of drafts vs the fp cache
    wrong-scan control (each request gets a different scan) for fp and the main nested spec
Part 2, memory under a 24 GiB cap (torch.cuda.set_per_process_memory_fraction): for each spec, the largest
    batch that fits and its throughput (drafts/s), on caption requests.

    python bench/kvquant_gpu.py [--quick] [--out bench/out/kvquant_gpu]
"""
import argparse
import json
import os
import sys
import time

R = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, f"{R}/pipeline")
import pandas as pd  # noqa: E402
import torch  # noqa: E402
from common import STORE  # noqa: E402

SPECS = ["fp", "nested4:w16:g16", "nested4", "nested4:w16:g16:k2", "nested2:w16:g16"]
MAIN = "nested4:w16:g16"
WANT = {"coco-caption": 768, "coco-qa": 512, "a-okvqa": 256}
BATCHES = [16, 32, 48, 64, 80, 96, 128, 160, 192, 256]
CAP_GIB = 24


def norm(s):
    return " ".join(str(s).lower().strip().rstrip(".").split())


def load_requests(scale):
    ref = pd.read_parquet(f"{STORE}/references.parquet")
    ref = ref[(ref.subject == 1) & (ref.split == "test")]
    rows = pd.concat([ref[ref.task == t].head(max(1, int(k * scale))) for t, k in WANT.items()])
    reqs = []
    for r in rows.itertuples():
        a = json.loads(r.answers)
        reqs.append({"subject": 1, "split": r.split, "sample": r.sample, "task": r.task, "chat_idx": int(r.chat_idx),
                     "refs": [str(x) for x in (a if isinstance(a, list) else [a])]})
    return reqs


def score(reqs, preds):
    from pycocoevalcap.bleu.bleu import Bleu
    from pycocoevalcap.cider.cider import Cider
    from pycocoevalcap.rouge.rouge import Rouge
    from pycocoevalcap.tokenizer.ptbtokenizer import PTBTokenizer
    out = {}
    cap = [i for i, r in enumerate(reqs) if r["task"].startswith("coco-caption")]
    if cap:
        tok = PTBTokenizer()
        gts = tok.tokenize({i: [{"caption": c} for c in reqs[i]["refs"]] for i in cap})
        res = tok.tokenize({i: [{"caption": preds[i]}] for i in cap})
        out["caption"] = {"n": len(cap), "BLEU-4": Bleu(4).compute_score(gts, res)[0][3],
                          "ROUGE-L": Rouge().compute_score(gts, res)[0], "CIDEr": Cider().compute_score(gts, res)[0]}
    for task in ("coco-qa", "a-okvqa"):
        ix = [i for i, r in enumerate(reqs) if r["task"] == task]
        if not ix:
            continue
        if task == "a-okvqa":  # multiple choice: the letter
            hit = [norm(preds[i])[:1] == norm(reqs[i]["refs"][0])[:1] for i in ix]
        else:
            hit = [norm(preds[i]) in {norm(x) for x in reqs[i]["refs"]} for i in ix]
        out[task] = {"n": len(ix), "accuracy": sum(hit) / len(ix)}
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--quick", action="store_true", help="1/16 of the requests, 3 batch sizes (plumbing check)")
    ap.add_argument("--out", default=f"{R}/bench/out/kvquant_gpu")
    args = ap.parse_args()
    out_dir = os.path.abspath(args.out)  # Model() chdirs into MindLLM/
    os.makedirs(out_dir, exist_ok=True)
    from generator import Model, ScanStore
    t = time.time()
    M = Model([1], kv="")
    total_gib = torch.cuda.get_device_properties(0).total_memory / 2**30
    print(f"model loaded in {time.time() - t:.0f} s on {M.gpu} ({total_gib:.0f} GiB), "
          f"{torch.cuda.memory_allocated() / 2**30:.1f} GiB weights", flush=True)
    reqs = load_requests(1 / 16 if args.quick else 1)
    scans = ScanStore()
    vox = {}
    for r in reqs:
        vox.setdefault(r["sample"], scans.get(1, r["split"], r["sample"]))
    samples = sorted(vox)
    nxt = {s: samples[(i + 1) % len(samples)] for i, s in enumerate(samples)}  # wrong scan: always another sample
    right = [(r, vox[r["sample"]]) for r in reqs]
    wrong = [(r, vox[nxt[r["sample"]]]) for r in reqs]
    print(f"{len(reqs)} requests, {len(samples)} distinct scans", flush=True)
    summary = {"gpu": M.gpu, "gpu_gib": round(total_gib, 1), "n_requests": len(reqs), "batch": 32, "quality": {},
               "memory_cap_gib": CAP_GIB, "memory": {}}

    # ---- part 1: quality
    preds = {}
    for spec in SPECS:
        M.kv = None if spec == "fp" else spec
        runs = [("right", right)] + ([("wrong", wrong)] if spec in ("fp", MAIN) else [])
        for name, data in runs:
            torch.cuda.reset_peak_memory_stats(); torch.cuda.synchronize()
            t = time.time()
            p = M.generate(data, max_batch=32)
            dt = time.time() - t
            res = {"seconds": round(dt, 1), "drafts_per_s": round(len(p) / dt, 2),
                   "peak_gib": round(torch.cuda.max_memory_allocated() / 2**30, 2), "scores": score(reqs, p)}
            if name == "right":
                preds[spec] = p
                if spec != "fp":
                    res["exact_match_vs_fp"] = round(sum(a == b for a, b in zip(p, preds["fp"])) / len(p), 4)
            summary["quality"][f"{spec}|{name}"] = res
            print(json.dumps({f"{spec}|{name}": res}), flush=True)
            with open(f"{out_dir}/drafts_{spec.replace(':', '_')}_{name}.jsonl", "w") as f:
                for r, d in zip(reqs, p):
                    f.write(json.dumps({**{k: r[k] for k in ("task", "sample", "chat_idx")}, "draft": d}) + "\n")
            json.dump(summary, open(f"{out_dir}/summary.json", "w"), indent=1)

    # ---- part 2: largest batch under a 24 GiB cap, and its throughput
    torch.cuda.empty_cache()
    torch.cuda.set_per_process_memory_fraction(min(1.0, CAP_GIB / total_gib))
    caps = [(r, v) for r, v in right if r["task"] == "coco-caption"]
    sizes = BATCHES[:3] if args.quick else BATCHES
    for spec in ["fp", MAIN, "nested2:w16:g16"]:
        M.kv = None if spec == "fp" else spec
        rows = []
        for bs in sizes:
            data = (caps * (2 * bs // len(caps) + 1))[:2 * bs]  # two full batches
            try:
                torch.cuda.empty_cache(); torch.cuda.reset_peak_memory_stats(); torch.cuda.synchronize()
                t = time.time()
                M.generate(data, max_batch=bs)
                dt = time.time() - t
                rows.append({"batch": bs, "ok": True, "drafts_per_s": round(len(data) / dt, 2),
                             "peak_gib": round(torch.cuda.max_memory_allocated() / 2**30, 2)})
            except torch.cuda.OutOfMemoryError:
                rows.append({"batch": bs, "ok": False})
                print(json.dumps({spec: rows[-1]}), flush=True)
                break
            print(json.dumps({spec: rows[-1]}), flush=True)
        ok = [r for r in rows if r["ok"]]
        summary["memory"][spec] = {"runs": rows, "max_batch": ok[-1]["batch"] if ok else 0,
                                   "best_drafts_per_s": max((r["drafts_per_s"] for r in ok), default=0)}
        json.dump(summary, open(f"{out_dir}/summary.json", "w"), indent=1)
    print("SUMMARY", json.dumps(summary), flush=True)


if __name__ == "__main__":
    main()
