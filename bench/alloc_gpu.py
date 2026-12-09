"""Why does fp generation OOM at batch 80 under a 24 GiB cap when batch 64 peaks at 19.9 GiB allocated?
Logs allocated AND reserved peaks per batch size, so allocator fragmentation shows as reserved >> allocated.
Run once per PYTORCH_CUDA_ALLOC_CONF (it must be set before CUDA starts), e.g. by bench/run_alloc_gpu.sbatch.

    python bench/alloc_gpu.py --label default|expandable [--out bench/out/alloc_gpu]
"""
import argparse
import json
import os
import sys
import time

R = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [f"{R}/pipeline", f"{R}/bench"]
import torch  # noqa: E402
from kvquant_gpu import load_requests  # noqa: E402

BATCHES = [64, 80, 96, 112, 128, 160, 192, 256]
CAP_GIB = 24
G = 2**30


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--label", required=True)
    ap.add_argument("--out", default=f"{R}/bench/out/alloc_gpu")
    args = ap.parse_args()
    out_dir = os.path.abspath(args.out)
    os.makedirs(out_dir, exist_ok=True)
    from generator import Model, ScanStore
    M = Model([1], kv="")  # defaults: encoder_chunk 8, last_logits on
    total = torch.cuda.get_device_properties(0).total_memory / G
    print(f"{args.label}: {M.gpu}, PYTORCH_CUDA_ALLOC_CONF={os.environ.get('PYTORCH_CUDA_ALLOC_CONF')!r}, "
          f"encoder_chunk={M.encoder_chunk}, last_logits={M.last_logits}", flush=True)
    reqs = [r for r in load_requests(1) if r["task"] == "coco-caption"]
    S = ScanStore()
    caps = [(r, S.get(1, r["split"], r["sample"])) for r in reqs]
    torch.cuda.set_per_process_memory_fraction(min(1.0, CAP_GIB / total))
    res = {"label": args.label, "alloc_conf": os.environ.get("PYTORCH_CUDA_ALLOC_CONF"), "gpu": M.gpu, "cap_gib": CAP_GIB, "runs": {}}
    for spec in ("fp", "nested4"):
        M.kv = None if spec == "fp" else spec
        rows = []
        for bs in BATCHES:
            d = (caps * (2 * bs // len(caps) + 1))[:2 * bs]
            torch.cuda.empty_cache(); torch.cuda.reset_peak_memory_stats(); torch.cuda.synchronize()
            try:
                t = time.time()
                M.generate(d, max_batch=bs)
                dt = time.time() - t
                row = {"batch": bs, "ok": True, "drafts_per_s": round(len(d) / dt, 2)}
            except torch.cuda.OutOfMemoryError as e:
                row = {"batch": bs, "ok": False, "error": str(e).split("\n")[0][:300]}
            row["peak_allocated_gib"] = round(torch.cuda.max_memory_allocated() / G, 2)
            row["peak_reserved_gib"] = round(torch.cuda.max_memory_reserved() / G, 2)
            rows.append(row)
            print(json.dumps({args.label: {spec: row}}), flush=True)
            if not row["ok"]:
                break
        res["runs"][spec] = rows
        json.dump(res, open(f"{out_dir}/{args.label}.json", "w"), indent=1)


if __name__ == "__main__":
    main()
