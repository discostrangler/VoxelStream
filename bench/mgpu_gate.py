"""Gate between the short and the full multi-GPU run: did the second GPU actually do work?
    python bench/mgpu_gate.py bench/out/mgpu_short bench/out/gpu_util_<jobid>.csv"""
import json
import sys

import pandas as pd

S = json.load(open(f"{sys.argv[1]}/summary.json"))
one = S["capacity_b32_l1"]["throughput"]["gpu_drafts_per_s"]
two = S["capacity_b32_l2"]["throughput"]["gpu_drafts_per_s"]
u = pd.read_csv(sys.argv[2], header=None, names=["ts", "gpu", "util", "mem"])
u["util"] = u.util.str.extract(r"(\d+)").astype(float)
busy = u[u.util > 50].groupby("gpu").size().to_dict()   # seconds each GPU spent above 50%
print(json.dumps({"b32x1_drafts_per_s": one, "b32x2_drafts_per_s": two, "ratio": two / one, "busy_seconds_by_gpu": busy}))
assert two / one > 1.5, "two GPUs are not ~2x one"
assert len(busy) == 2 and min(busy.values()) > 20, "both GPUs should be busy"
print("GATE OK")
