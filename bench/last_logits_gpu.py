"""GPU check of prefill logits for the last position only (generate_batched(last_logits=True)), with the
fMRI encoder in chunks of 8 throughout.

1. quality, 1,536 subject-1 requests at batch 32: last_logits on vs off (identical drafts, CIDEr / QA)
2. under a 24 GiB cap: largest batch + drafts/s for fp, nested4 (w64) and nested4:w16:g16, all with last_logits

    python bench/last_logits_gpu.py [--quick] [--out bench/out/last_logits_gpu]
"""
import argparse
import json
import os
import sys
import time

R = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [f"{R}/pipeline", f"{R}/bench"]
import torch  # noqa: E402
from kvquant_gpu import load_requests, score  # noqa: E402

BATCHES = [64, 80, 96, 128, 160, 192, 256, 320, 384]
CAP_GIB = 24


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--quick", action="store_true")
    ap.add_argument("--out", default=f"{R}/bench/out/last_logits_gpu")
    args = ap.parse_args()
    out_dir = os.path.abspath(args.out)
    os.makedirs(out_dir, exist_ok=True)
    from generator import Model, ScanStore
    M = Model([1], kv="", encoder_chunk=8)
    total = torch.cuda.get_device_properties(0).total_memory / 2**30
    print(f"{M.gpu} ({total:.0f} GiB), weights {torch.cuda.memory_allocated() / 2**30:.1f} GiB", flush=True)
    reqs = load_requests(1 / 16 if args.quick else 1)
    S = ScanStore()
    vox = {}
    for r in reqs:
        vox.setdefault(r["sample"], S.get(1, r["split"], r["sample"]))
    data = [(r, vox[r["sample"]]) for r in reqs]
    caps = [d for d in data if d[0]["task"] == "coco-caption"]
    summary = {"gpu": M.gpu, "encoder_chunk": 8, "quality": {}, "memory_cap_gib": CAP_GIB, "memory": {}}
    save = lambda: json.dump(summary, open(f"{out_dir}/summary.json", "w"), indent=1)  # noqa: E731

    preds = {}
    for last in (False, True):
        M.last_logits = last
        torch.cuda.empty_cache(); torch.cuda.reset_peak_memory_stats()
        t = time.time()
        p = M.generate(data, max_batch=32)
        dt = time.time() - t
        preds[last] = p
        res = {"drafts_per_s": round(len(p) / dt, 2), "peak_gib": round(torch.cuda.max_memory_allocated() / 2**30, 2),
               "scores": score(reqs, p)}
        if last:
            res["identical_drafts_vs_full_logits"] = round(sum(a == b for a, b in zip(p, preds[False])) / len(p), 4)
        summary["quality"][f"last_logits={last}"] = res
        print(json.dumps({f"last_logits={last}": res}), flush=True)
        save()

    torch.cuda.empty_cache()
    torch.cuda.set_per_process_memory_fraction(min(1.0, CAP_GIB / total))
    M.last_logits = True
    for spec in ("fp", "nested4", "nested4:w16:g16"):
        M.kv = None if spec == "fp" else spec
        rows = []
        for bs in (BATCHES[:3] if args.quick else BATCHES):
            d = (caps * (2 * bs // len(caps) + 1))[:2 * bs]
            try:
                torch.cuda.empty_cache(); torch.cuda.reset_peak_memory_stats(); torch.cuda.synchronize()
                t = time.time()
                M.generate(d, max_batch=bs)
                dt = time.time() - t
                rows.append({"batch": bs, "ok": True, "drafts_per_s": round(len(d) / dt, 2),
                             "peak_gib": round(torch.cuda.max_memory_allocated() / 2**30, 2)})
            except torch.cuda.OutOfMemoryError:
                rows.append({"batch": bs, "ok": False})
            print(json.dumps({spec: rows[-1]}), flush=True)
            if not rows[-1]["ok"]:
                break
        ok = [r for r in rows if r["ok"]]
        summary["memory"][spec] = {"runs": rows, "max_batch": ok[-1]["batch"] if ok else 0,
                                   "best_drafts_per_s": max((r["drafts_per_s"] for r in ok), default=0)}
        save()
    print("SUMMARY", json.dumps(summary), flush=True)


if __name__ == "__main__":
    main()
