"""GPU check of fMRI-encoder micro-batching (MindLLM.encode_fmri, encoder_chunk) and its effect on batch size.

1. encoder alone: peak memory per batch size, whole batch vs chunks of 8
2. quality, 1,536 subject-1 requests at batch 32: encoder_chunk 8 vs none (CIDEr / QA / identical drafts)
3. under a 24 GiB cap: largest batch + drafts/s for
       fp cache, chunk none | fp cache, chunk 8 | nested4 (w64), chunk 8 | nested4:w16:g16, chunk 8

    python bench/encoder_chunk_gpu.py [--quick] [--out bench/out/encoder_chunk_gpu]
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

BATCHES = [32, 64, 80, 96, 128, 160, 192, 256, 320]
CAP_GIB = 24
CHUNK = 8


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--quick", action="store_true")
    ap.add_argument("--out", default=f"{R}/bench/out/encoder_chunk_gpu")
    args = ap.parse_args()
    out_dir = os.path.abspath(args.out)
    os.makedirs(out_dir, exist_ok=True)
    from generator import Model, ScanStore
    from lightning.pytorch.utilities import move_data_to_device
    M = Model([1], kv="")
    total = torch.cuda.get_device_properties(0).total_memory / 2**30
    w = torch.cuda.memory_allocated() / 2**30
    print(f"{M.gpu} ({total:.0f} GiB), weights {w:.1f} GiB", flush=True)
    reqs = load_requests(1 / 16 if args.quick else 1)
    S = ScanStore()
    vox = {}
    for r in reqs:
        vox.setdefault(r["sample"], S.get(1, r["split"], r["sample"]))
    data = [(r, vox[r["sample"]]) for r in reqs]
    caps = [d for d in data if d[0]["task"] == "coco-caption"]
    summary = {"gpu": M.gpu, "weights_gib": round(w, 2), "chunk": CHUNK, "encoder_peak_gib": {}, "quality": {}, "memory": {}}
    save = lambda: json.dump(summary, open(f"{out_dir}/summary.json", "w"), indent=1)  # noqa: E731

    # 1. encoder alone
    for bs in ([32, 64] if args.quick else [16, 32, 64, 128]):
        b = move_data_to_device(M.prompter.batch((caps * (bs // len(caps) + 1))[:bs]), M.device)
        row = {}
        for c in (None, CHUNK):
            try:
                torch.cuda.empty_cache(); torch.cuda.reset_peak_memory_stats()
                with torch.no_grad():
                    M.model.encode_fmri(c, **b)
                torch.cuda.synchronize()
                row[str(c)] = round(torch.cuda.max_memory_allocated() / 2**30 - w, 2)
            except torch.cuda.OutOfMemoryError:
                row[str(c)] = "OOM"
        summary["encoder_peak_gib"][bs] = row
        print(json.dumps({"encoder_extra_gib_at_batch": bs, **row}), flush=True)
        del b
    save()

    # 2. quality at batch 32
    preds = {}
    for c in (None, CHUNK):
        M.encoder_chunk = c
        torch.cuda.empty_cache(); torch.cuda.reset_peak_memory_stats()
        t = time.time()
        p = M.generate(data, max_batch=32)
        dt = time.time() - t
        preds[c] = p
        res = {"drafts_per_s": round(len(p) / dt, 2), "peak_gib": round(torch.cuda.max_memory_allocated() / 2**30, 2),
               "scores": score(reqs, p)}
        if c:
            res["identical_drafts_vs_unchunked"] = round(sum(a == b for a, b in zip(p, preds[None])) / len(p), 4)
        summary["quality"][str(c)] = res
        print(json.dumps({f"chunk={c}": res}), flush=True)
        save()

    # 3. largest batch under the cap
    torch.cuda.empty_cache()
    torch.cuda.set_per_process_memory_fraction(min(1.0, CAP_GIB / total))
    configs = [("fp", None), ("fp", CHUNK), ("nested4", CHUNK), ("nested4:w16:g16", CHUNK)]
    for spec, c in configs:
        M.kv, M.encoder_chunk = (None if spec == "fp" else spec), c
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
            print(json.dumps({f"{spec}|chunk={c}": rows[-1]}), flush=True)
            if not rows[-1]["ok"]:
                break
        ok = [r for r in rows if r["ok"]]
        summary["memory"][f"{spec}|chunk={c}"] = {"runs": rows, "max_batch": ok[-1]["batch"] if ok else 0,
                                                 "best_drafts_per_s": max((r["drafts_per_s"] for r in ok), default=0)}
        save()
    print("SUMMARY", json.dumps(summary), flush=True)


if __name__ == "__main__":
    main()
