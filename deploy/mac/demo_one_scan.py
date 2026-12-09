"""Live demo: decode ONE real NSD scan with the real MindLLM on the Mac's GPU (MPS).

    cd ~/dev/bigdata-project-prod
    NS_DEVICE=mps PYTORCH_ENABLE_MPS_FALLBACK=1 NS_SKIP_SCORING_METRICS=1 \
        .venv/bin/python deploy/mac/demo_one_scan.py --sample sample000001306

Loads the model once (~1-3 min), then prints the draft for the chosen scan and the reference
captions from demo/mac_live/<sample>.json. For the full-pipeline version of the same study, send
demo/mac_live/items.parquet through the homelab replay (see deploy/mac/README.md).
"""
import argparse
import json
import os
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path[:0] = [os.path.join(ROOT, "pipeline"), ROOT]
import common  # noqa: E402
import generator as G  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--subject", type=int, default=1)
    ap.add_argument("--sample", default="sample000001306")
    ap.add_argument("--task", default="coco-caption")
    ap.add_argument("--chat-idx", type=int, default=0)
    args = ap.parse_args()

    meta_path = os.path.join(ROOT, "demo", "mac_live", args.sample + ".json")
    refs = None
    if os.path.exists(meta_path):
        refs = json.load(open(meta_path)).get("references")

    store = G.ScanStore()
    voxels = store.get(args.subject, "test", args.sample)
    print(json.dumps({"event": "scan_loaded", "sample": args.sample, "n_voxels": int(voxels.size),
                      "voxel_mean": round(float(voxels.mean()), 4), "device": os.environ.get("NS_DEVICE")}),
          flush=True)

    t = time.time()
    model = G.Model([args.subject])
    print(json.dumps({"event": "ready", "gpu": model.gpu, "load_seconds": round(time.time() - t, 1)}), flush=True)

    req = {"subject": args.subject, "split": "test", "sample": args.sample,
           "task": args.task, "chat_idx": args.chat_idx}
    t = time.time()
    draft = model.generate([(req, voxels)])[0]
    secs = time.time() - t

    print(json.dumps({"draft": draft, "seconds": round(secs, 1)}, indent=2), flush=True)
    if refs:
        print("references:", json.dumps(refs[:3], indent=1))


if __name__ == "__main__":
    main()
