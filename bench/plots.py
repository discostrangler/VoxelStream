"""Figures for the report, from the saved bench outputs (no re-running). Each figure is drawn only if its
inputs exist, so this can run after the model bench alone.

    python bench/plots.py --model bench/out/h100 --pipeline bench/out/pipeline_h100 --out bench/figures
"""
import argparse
import glob
import json
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

# categorical slots 1-4 of the validated default palette, fixed order (dataviz skill, references/palette.md)
C = ["#257de0", "#f47230", "#00b894", "#f2a600"]
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"
plt.rcParams.update({"font.size": 10, "axes.edgecolor": INK2, "axes.labelcolor": INK, "xtick.color": INK2,
                     "ytick.color": INK2, "axes.grid": True, "grid.color": GRID, "grid.linewidth": .8,
                     "axes.axisbelow": True, "axes.spines.top": False, "axes.spines.right": False,
                     "figure.facecolor": "white", "axes.titleweight": "bold", "axes.titlesize": 11,
                     "legend.frameon": False, "lines.linewidth": 2})


def save(fig, out, name):
    fig.tight_layout()
    fig.savefig(f"{out}/{name}.png", dpi=160)
    plt.close(fig)
    print("wrote", f"{out}/{name}.png")


def fig_batching(model, out):
    p = f"{model}/batching.csv"
    if not os.path.exists(p):
        return
    d = pd.read_csv(p)
    fig, ax = plt.subplots(1, 3, figsize=(12, 3.4))
    for a, col, title, fmt in [(ax[0], "drafts_per_s", "Drafts per second (one GPU)", "{:.1f}"),
                               (ax[1], "batch_latency_p50_s", "Seconds per GPU pass (median)", "{:.2f}"),
                               (ax[2], "identical_to_batch1", "Drafts identical to batch size 1", "{:.0%}")]:
        a.plot(d.batch_size, d[col], color=C[0], marker="o", ms=6)
        for x, y in zip(d.batch_size, d[col]):
            a.annotate(fmt.format(y), (x, y), textcoords="offset points", xytext=(0, 7), ha="center", color=INK, fontsize=8)
        a.set_xscale("log", base=2); a.set_xticks(d.batch_size, d.batch_size); a.set_xlabel("batch size")
        a.set_title(title, loc="left")
    ax[2].set_ylim(0, 1.1)
    save(fig, out, "1_batching_model_alone")


def fig_quality(model, out):
    p = f"{model}/quality.json"
    if not os.path.exists(p):
        return
    q = json.load(open(p))["tasks"]
    metric = {"coco-caption": "CIDEr", "coco-caption-previous": "CIDEr", "coco-qa": "accuracy", "a-okvqa": "accuracy"}
    tasks = [t for t in metric if t in q]
    fig, ax = plt.subplots(1, len(tasks), figsize=(3.1 * len(tasks), 3.6))
    for a, t in zip(np.atleast_1d(ax), tasks):
        m = q[t][metric[t]]
        vals = [m["real"], m["wrong_study"]]
        bars = a.bar([0, 1], vals, color=[C[0], C[1]], width=.6, edgecolor="white", linewidth=2)
        for b_, v in zip(bars, vals):
            a.annotate(f"{v:.2f}", (b_.get_x() + b_.get_width() / 2, v), textcoords="offset points", xytext=(0, 3),
                       ha="center", color=INK, fontsize=9)
        lo, hi = m["diff_95ci"]
        a.set_xticks([0, 1], ["own scan", "wrong scan"])
        a.set_title(f"{t}\n{metric[t]}, n={q[t]['n']}", loc="left", fontsize=10)
        a.set_xlabel(f"gap {m['diff']:+.2f}  (95% CI {lo:+.2f} to {hi:+.2f})", color=INK, fontsize=9)
    save(fig, out, "5_quality_wrong_study_control")


def fig_capacity(S, out):
    caps = sorted([v for k, v in S.items() if k.startswith("capacity_")], key=lambda v: (v["lanes"], v["batch"]))
    if not caps:
        return
    lab = [f"b{v['batch']}×{v['lanes']}" + (f"\n{v['gpus']} GPUs" if v.get("gpus", 1) > 1 else "") for v in caps]
    g = [v["throughput"]["gpu_drafts_per_s"] or 0 for v in caps]
    e = [v["throughput"]["e2e_reports_per_s"] or 0 for v in caps]
    x = np.arange(len(caps)); w = .38
    fig, a = plt.subplots(figsize=(9, 3.8))
    for off, vals, col, name in [(-w / 2, g, C[0], "GPU workers: drafts generated / s"),
                                 (w / 2, e, C[1], "whole pipeline: reports stored / s")]:
        bars = a.bar(x + off, vals, w, color=col, label=name, edgecolor="white", linewidth=2)
        for b_, v in zip(bars, vals):
            a.annotate(f"{v:.1f}", (b_.get_x() + b_.get_width() / 2, v), textcoords="offset points", xytext=(0, 2),
                       ha="center", fontsize=8, color=INK)
    a.set_xticks(x, lab); a.set_xlabel("batch size × worker lanes" + (" on one GPU" if all(v.get("gpus", 1) == 1 for v in caps) else "")); a.set_ylabel("per second")
    a.set_title("Capacity: burst of requests through the full pipeline", loc="left"); a.legend(loc="upper left")
    save(fig, out, "2_capacity_by_config")


def inflight(ev, t0):
    """Studies uploaded but not yet stored, over time (queue depth through the whole pipeline)."""
    up = ev[ev.type == "StudyUploaded"].groupby("request_id").ts.min()
    st = ev[ev.type == "DraftStored"].groupby("request_id").ts.min().reindex(up.index)
    t = np.arange(0, (st.max() if st.notna().any() else up.max()) - t0 + 5, 1.0)
    return t, np.array([((up - t0 <= s) & ~(st - t0 <= s)).sum() for s in t])


def fig_load(S, P, out):
    keys = [k for k in ("load_0.5x", "load_1.0x", "load_1.5x") if k in S]
    if not keys:
        return
    fig, ax = plt.subplots(1, 2, figsize=(12, 3.8))
    for i, k in enumerate(keys):
        evp = f"{P}/{k}/events.parquet"
        if os.path.exists(evp):
            ev = pd.read_parquet(evp)
            t, n = inflight(ev, ev.ts.min())
            ax[0].plot(t, n, color=C[i], label=f"{k[5:]} capacity ({S[k]['rate']}/s)")
    ax[0].set_xlabel("seconds since first upload"); ax[0].set_ylabel("studies in flight")
    ax[0].set_title("Queue depth (uploaded, not yet stored)", loc="left"); ax[0].legend()
    lat = [S[k]["latency_s"]["upload_to_stored"] for k in keys]
    x = np.arange(len(keys))
    for j, (q, col) in enumerate([("p50", C[0]), ("p95", C[1])]):
        y = [l[q] for l in lat]
        ax[1].plot(x, y, color=col, marker="o", ms=6, label=q)
        for xi, yi in zip(x, y):
            ax[1].annotate(f"{yi:.1f}s", (xi, yi), textcoords="offset points", xytext=(0, 7), ha="center", fontsize=8, color=INK)
    ax[1].set_xticks(x, [k[5:] for k in keys]); ax[1].set_xlabel("offered load (× measured capacity)")
    ax[1].set_ylabel("seconds"); ax[1].set_title("Upload → stored report", loc="left"); ax[1].legend()
    ax[1].set_ylim(bottom=0)
    save(fig, out, "3_load_sweep")


def fig_stages(S, out):
    steps = [k for k in S if k.startswith(("capacity_", "load_", "burst_", "parity")) and S[k].get("latency_s")]
    if not steps:
        return
    stages = [("upload_to_validated", "validate (Spark)"), ("validated_to_started", "wait for a GPU worker"),
              ("started_to_generated", "generate (GPU)"), ("generated_to_stored", "store + confirm (Spark/Delta)")]
    fig, a = plt.subplots(figsize=(10, 0.42 * len(steps) + 1.4))
    left = np.zeros(len(steps))
    for (key, name), col in zip(stages, C):
        v = np.array([(S[s]["latency_s"].get(key) or {}).get("p50") or 0 for s in steps])
        a.barh(steps, v, left=left, color=col, label=name, edgecolor="white", linewidth=2, height=.7)
        left += v
    a.invert_yaxis(); a.set_xlabel("median seconds per stage"); a.grid(axis="y", visible=False)
    a.set_title("Where a request's time goes (median of each stage)", loc="left")
    a.legend(loc="lower center", bbox_to_anchor=(.5, 1.06), ncol=4, fontsize=8)
    save(fig, out, "4_stage_breakdown")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model")
    ap.add_argument("--pipeline")
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    if a.model:
        fig_batching(a.model, a.out); fig_quality(a.model, a.out)
    if a.pipeline and os.path.exists(f"{a.pipeline}/summary.json"):
        S = json.load(open(f"{a.pipeline}/summary.json"))
        fig_capacity(S, a.out); fig_load(S, a.pipeline, a.out); fig_stages(S, a.out)


if __name__ == "__main__":
    main()
