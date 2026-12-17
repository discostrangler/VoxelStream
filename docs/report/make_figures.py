"""Generate every figure for the DUMMY-NAME report from the saved bench outputs (no re-running).

Run from the repository root:
    .venv/bin/python docs/report/make_figures.py [--only name ...] [--raw-root PATH]

Inputs (read only):
    bench/out/h100/batching.csv, quality.json           model-only measurements (Figures 4, 9)
    bench/out/pipeline_h100_v2/summary.json             full pipeline on one H100 (Figures 5-7)
    bench/out/pipeline_h100_2gpu/summary.json           two H100s (Figure 8)
    bench/out/spark_ceiling_v2/summary.json              Spark-only storage ceiling (Figure 8)
    <raw-root>/pipeline_h100_v2/<step>/events.parquet    per-request events behind the queue depth (Figure 6)

The per-request events.parquet files are not committed. --raw-root names a bench/out directory that
still holds them (default: this repository's bench/out).
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch, Patch
from matplotlib.ticker import NullLocator

import figure_style as fs
from figure_style import (BLUE, BLUE_FILL, GREEN, GREEN_FILL, GREY, GREY_FILL, INK, LOAD_COLORS, MUTED,
                          ORANGE, ORANGE_FILL, ORANGE_LIGHT, OTHER, PURPLE, PURPLE_FILL, RED, RED_FILL,
                          WAIT, heading, value_label)

ROOT = Path(__file__).resolve().parents[2]
BENCH = ROOT / "bench" / "out"
OUT = Path(__file__).resolve().parent / "figures"

MODEL = BENCH / "h100"
PIPE1 = BENCH / "pipeline_h100_v2"
PIPE2 = BENCH / "pipeline_h100_2gpu"
CEILING = BENCH / "spark_ceiling_v2"
RAW = BENCH  # overridden by --raw-root


def load(p: Path) -> dict:
    return json.loads(p.read_text())


# ---------------------------------------------------------------------------
# Figure 4 - model-only batching on one H100
# ---------------------------------------------------------------------------
def line_labels(ax, x, y, fmt: str) -> None:
    """Value labels below and right of each point of a rising line: the only position that neither
    the incoming nor the outgoing segment runs through. The last label sits above its point so that
    it stays inside the panel."""
    for i, (xi, yi) in enumerate(zip(x, y)):
        if i == len(x) - 1:
            value_label(ax, xi, yi, fmt.format(yi), dy=4)
        else:
            value_label(ax, xi, yi, fmt.format(yi), dx=4, dy=-2.5, ha="left", va="top")


def fig_batching():
    d = pd.read_csv(MODEL / "batching.csv")
    x = d.batch_size.to_numpy()
    fig, (a, b, c) = fs.new_row(3, 56)
    for ax in (a, b, c):
        ax.set_xscale("log", base=2)
        ax.set_xticks(x, [str(v) for v in x])
        ax.minorticks_off()
        ax.set_xlim(0.8, 82)
    heading(a, "Throughput")
    heading(b, "Peak GPU memory")
    heading(c, "Output parity")

    a.plot(x, d.drafts_per_s, color=GREEN, marker="o", mec="white", zorder=3)
    line_labels(a, x, d.drafts_per_s, "{:.1f}")
    a.set_ylim(0, 78)
    a.set_yticks([0, 20, 40, 60])
    a.set_ylabel("Drafts per second")
    a.text(0.03, 0.97, "8.9× from batch 1 to 64", transform=a.transAxes, ha="left", va="top",
           fontsize=6.5, color=MUTED)

    b.plot(x, d.peak_gpu_GiB, color=GREY, marker="o", mec="white", zorder=3)
    line_labels(b, x, d.peak_gpu_GiB, "{:.1f}")
    b.set_ylim(0, 29)
    b.set_yticks([0, 10, 20])
    b.set_ylabel("GPU memory (GiB)")

    c.axhline(1, color=MUTED, lw=0.5, ls=(0, (3, 2)), zorder=1)
    c.plot(x, d.identical_to_batch1, color=BLUE, marker="o", mec="white", ls="none", zorder=3)
    for xi, yi in zip(x, d.identical_to_batch1):
        value_label(c, xi, yi, f"{yi:.0%}", dy=-5, va="top")
    c.set_ylim(0, 1.1)
    c.set_yticks([0, .25, .5, .75, 1], ["0", "25%", "50%", "75%", "100%"])
    c.set_ylabel("Drafts identical to batch 1")
    fig.supxlabel("Batch size")
    fs.finish(fig, "batching", OUT, {a: "a", b: "b", c: "c"}, [("row", [a, b, c], None)],
              note="One H100; 128 requests, subject 1.")


# ---------------------------------------------------------------------------
# Figures 5 and 8 - capacity of the full pipeline by configuration
# ---------------------------------------------------------------------------
def lane_label(v: dict) -> str:
    lanes = "lane" if v["lanes"] == 1 else "lanes"
    gpus = f", {v['gpus']} GPUs" if v.get("gpus", 1) > 1 else ""
    return f"batch {v['batch']} × {v['lanes']} {lanes}{gpus}"


def capacity_axes(S, keys, height_mm, xmax, legend_title, ticks, label_inside_below=None):
    """Horizontal bars per configuration. Labels for values above ``label_inside_below`` are drawn
    inside the bar so that they cannot run into a reference line placed further right."""
    rows = [S[k] for k in keys]
    gen = np.array([r["throughput"]["gpu_drafts_per_s"] for r in rows])
    sto = np.array([r["throughput"]["e2e_reports_per_s"] for r in rows])
    fig, (ax,) = fs.new_row(1, height_mm)
    n = len(rows)
    ys = np.arange(n)[::-1]
    h, g = 0.34, 0.05
    ax.barh(ys + h / 2 + g, gen, height=h, color=GREEN, zorder=2)
    ax.barh(ys - h / 2 - g, sto, height=h, color=BLUE, zorder=2)
    for y, gv, sv in zip(ys, gen, sto):
        inside = label_inside_below is not None and gv > label_inside_below
        ax.text(gv - (xmax * 0.012 if inside else -xmax * 0.012), y + h / 2 + g, f"{gv:.1f}", va="center",
                ha="right" if inside else "left", fontsize=6.3, color="white" if inside else INK)
        ax.text(sv + xmax * 0.012, y - h / 2 - g, f"{sv:.1f}", va="center", ha="left", fontsize=6.3)
    ax.set_yticks(ys, [lane_label(r) for r in rows])
    ax.set_ylim(-0.6, n - 0.4)
    ax.set_xlim(0, xmax)
    ax.set_xticks(ticks)
    ax.xaxis.set_minor_locator(NullLocator())
    ax.set_xlabel("Requests per second")
    handles = [Patch(color=GREEN, label="Drafts generated per second (GPU workers)"),
               Patch(color=BLUE, label="Reports stored per second (whole pipeline)")]
    leg = ax.legend(handles=handles, loc="upper right", title=legend_title, alignment="left")
    if legend_title:
        leg.get_title().set_horizontalalignment("left")
    else:
        leg.remove()
    return fig, ax, ys, h, g


def fig_capacity_1gpu():
    S = load(PIPE1 / "summary.json")
    keys = ["capacity_b1_l1", "capacity_b8_l1", "capacity_b16_l1", "capacity_b32_l1", "capacity_b16_l2"]
    fig, ax, ys, h, g = capacity_axes(S, keys, 62, 52, "Burst of 2,000 requests on one H100", [0, 10, 20, 30, 40, 50])
    heading(ax, "Batching lifts stored throughput 5.0×; a second lane adds little")
    ax.text(36, ys[-1] - h / 2 - g, "+2.6 reports/s\nwith a second lane", va="center", ha="left",
            fontsize=6.3, color=MUTED)
    fs.finish(fig, "capacity_1gpu", OUT, {}, [("row", [ax], None)])


def fig_capacity_2gpu():
    S = load(PIPE2 / "summary.json")
    ceil = load(CEILING / "summary.json")["capacity_b32_l4"]["throughput"]["e2e_reports_per_s"]
    keys = ["capacity_b32_l1", "capacity_b32_l2", "capacity_b64_l2"]
    fig, ax, ys, h, g = capacity_axes(S, keys, 52, 128, None, [0, 25, 50, 75, 100, 125],
                                      label_inside_below=ceil - 12)
    heading(ax, "A second GPU scales generation 1.93×; storage becomes the limit")
    ax.axvline(ceil, color=MUTED, lw=0.7, ls=(0, (4, 2)), zorder=1)
    ax.text(ceil - 3, ys[0] + h / 2 + g + 0.3, f"Spark-only storage ceiling: {ceil:.1f} reports/s",
            ha="right", va="bottom", fontsize=6.3, color=MUTED)
    ax.text(91, ys[1] + h / 2 + g, "× 1.93", va="center", ha="left", fontsize=6.3, color=MUTED)
    ax.text(74.5, ys[1] - h / 2 - g, "× 1.77", va="center", ha="left", fontsize=6.3, color=MUTED)
    leg = fig.legend(handles=[Patch(color=GREEN, label="Drafts generated per second (GPU workers)"),
                             Patch(color=BLUE, label="Reports stored per second (whole pipeline)")],
                     loc="outside lower center", ncol=2, title="Burst of 4,000 requests")
    leg.get_title().set_horizontalalignment("left")
    fs.finish(fig, "capacity_2gpu", OUT, {}, [("row", [ax], None)])


# ---------------------------------------------------------------------------
# Figure 6 - load sweep on one GPU
# ---------------------------------------------------------------------------
def inflight(ev: pd.DataFrame):
    """Studies uploaded but not yet stored, per second (the same measure as bench/plots.py)."""
    up = ev[ev.type == "StudyUploaded"].groupby("request_id").ts.min()
    st = ev[ev.type == "DraftStored"].groupby("request_id").ts.min().reindex(up.index)
    t0 = ev.ts.min()
    t = np.arange(0, (st.max() - t0) + 5, 1.0)
    return t, np.array([((up - t0 <= s) & ~(st - t0 <= s)).sum() for s in t])


def fig_load():
    S = load(PIPE1 / "summary.json")
    keys = ["load_0.5x", "load_1.0x", "load_1.5x"]
    fig, (a, b) = fs.new_row(2, 70)
    heading(a, "Backlog over time at three offered loads")
    heading(b, "Upload-to-stored latency")
    a.axvspan(0, 120, color="#F2F2F2", lw=0, zorder=0)
    for i, k in enumerate(keys):
        p = RAW / "pipeline_h100_v2" / k / "events.parquet"
        if not p.exists():
            raise SystemExit(f"missing {p}: per-request events are needed for the queue depth; use --raw-root")
        t, n = inflight(pd.read_parquet(p, columns=["request_id", "type", "ts"]))
        a.plot(t, n, color=LOAD_COLORS[i], lw=1.1, label=f"{float(k[5:-1]):.1f}× capacity")
    a.set_xlim(0, 158)
    a.set_ylim(0, 2350)
    a.set_xticks([0, 40, 80, 120, 160])
    a.yaxis.set_minor_locator(NullLocator())
    a.set_xlabel("Seconds since first upload")
    a.set_ylabel("Studies in flight")
    a.legend(loc="upper left", labelspacing=0.35, handlelength=1.2)
    a.text(86, 2270, "uploads offered (120 s)", ha="center", va="center", fontsize=6.3, color=MUTED)
    a.text(139, 2270, "draining", ha="center", va="center", fontsize=6.3, color=MUTED)

    xs = [0.5, 1.0, 1.5]
    p50 = [S[k]["latency_s"]["upload_to_stored"]["p50"] for k in keys]
    p95 = [S[k]["latency_s"]["upload_to_stored"]["p95"] for k in keys]
    b.plot(xs, p50, color=BLUE, marker="o", mec="white", label="median (p50)")
    b.plot(xs, p95, color=GREY, marker="^", mfc="white", mec=GREY, label="p95")
    for xi, yi in zip(xs, p50):
        value_label(b, xi, yi, f"{yi:.1f} s", dy=-7, va="top")
    for xi, yi in zip(xs, p95):
        value_label(b, xi, yi, f"{yi:.1f} s", dy=4)
    b.set_xticks(xs, [f"{x:.1f}×\n{S[k]['rate']:.1f} requests/s" for x, k in zip(xs, keys)])
    b.xaxis.set_minor_locator(NullLocator())
    b.set_xlim(0.36, 1.64)
    b.set_ylim(0, 45)
    b.set_yticks([0, 10, 20, 30, 40])
    b.yaxis.set_minor_locator(NullLocator())
    b.set_xlabel("Offered load")
    b.set_ylabel("Seconds from upload to stored report")
    b.legend(loc="upper left")
    fs.finish(fig, "load_sweep", OUT, {a: "a", b: "b"}, [("row", [a, b], None)])


# ---------------------------------------------------------------------------
# Figure 7 - where the time goes, in the two regimes
# ---------------------------------------------------------------------------
STAGES = [("upload_to_validated", "Validate (Spark)", ORANGE_LIGHT, INK),
          ("validated_to_started", "Wait for a GPU", WAIT, INK),
          ("started_to_generated", "Generate (GPU)", GREEN, "white"),
          ("generated_to_stored", "Store and confirm (Spark, Delta Lake)", ORANGE, "white")]


def fig_stages():
    S = load(PIPE1 / "summary.json")
    calm = [("load_0.5x", "Load, 0.5× capacity"), ("load_1.0x", "Load, 1.0× capacity"),
            ("load_1.5x", "Load, 1.5× capacity"), ("burst_100", "Burst of 100"),
            ("burst_1000", "Burst of 1,000")]
    busy = [("capacity_b1_l1", "Batch 1 × 1 lane"), ("capacity_b8_l1", "Batch 8 × 1 lane"),
            ("capacity_b16_l1", "Batch 16 × 1 lane"), ("capacity_b32_l1", "Batch 32 × 1 lane"),
            ("capacity_b16_l2", "Batch 16 × 2 lanes"), ("burst_5000", "Burst of 5,000"),
            ("parity", "Parity run")]
    fig, (a, b) = fs.new_row(2, 84)
    heading(a, "GPU keeps up: storage dominates")
    heading(b, "GPU saturated: GPU wait dominates")
    pitch_rows = len(busy)
    for ax, rows, xmax, label_min in ((a, calm, 40, 3.4), (b, busy, 165, 20)):
        n = len(rows)
        ys = np.arange(n)[::-1]
        left = np.zeros(n)
        for key, name, color, tc in STAGES:
            v = np.array([(S[s]["latency_s"].get(key) or {}).get("p50") or 0 for s, _ in rows])
            ax.barh(ys, v, left=left, height=0.62, color=color, edgecolor="white", lw=0.6, zorder=2)
            for y, l0, w in zip(ys, left, v):
                if w >= label_min and color in (GREEN, ORANGE, WAIT):
                    ax.text(l0 + w / 2, y, f"{w:.1f}", ha="center", va="center", fontsize=6, color=tc,
                            zorder=3)
            left = left + v
        ax.set_yticks(ys, [name for _, name in rows])
        ax.set_ylim(-0.6, pitch_rows - 0.4)
        ax.set_xlim(0, xmax)
        ax.set_xticks(np.arange(0, xmax + 1, 40 if xmax > 100 else 10))
        ax.xaxis.set_minor_locator(NullLocator())
        ax.set_yticks(np.arange(-0.6, pitch_rows, 1), minor=True)
        ax.tick_params(which="minor", left=True, length=2.2, width=0.4, color="#C8C8C8")
    val = [S[s]["latency_s"]["upload_to_validated"]["p50"] for s, _ in calm + busy]
    a.text(0.98, 0.845, f"Validation (pale orange) takes {min(val):.1f}–{max(val):.1f} s in every row,\n"
                       "too little to label at this scale.", transform=a.transAxes, ha="right", va="center",
           fontsize=6.3, color=MUTED)
    fig.legend(handles=[Patch(color=c, label=n) for _, n, c, _ in STAGES], loc="outside upper center",
               ncol=4, columnspacing=2.4, handlelength=1.3, handletextpad=0.5)
    fig.supxlabel("Median seconds per stage, from upload to stored report")
    fs.finish(fig, "stage_breakdown", OUT, {a: "a", b: "b"}, [("row", [a, b], None)])


# ---------------------------------------------------------------------------
# Figure 9 - wrong-scan control
# ---------------------------------------------------------------------------
def fig_quality():
    q = load(MODEL / "quality.json")["tasks"]
    rows = [("coco-caption", "CIDEr", "COCO caption"),
            ("coco-qa", "accuracy", "COCO question answering"),
            ("coco-caption-previous", "CIDEr", "COCO caption of the previous image"),
            ("a-okvqa", "accuracy", "A-OKVQA")]
    fig, (a, b) = fs.new_row(2, 62, wspace=0.06)
    heading(a, "Score with the own scan and with another scan")
    heading(b, "Paired difference (own − another), 95% CI")
    n = len(rows)
    ys = np.arange(n)[::-1]
    ylo, yhi = -0.6, n - 0.4
    for ax in (a, b):
        ax.set_ylim(ylo, yhi)
        ax.set_yticks(ys)
    a.set_yticks(ys, [f"{name}\n{metric}, n = {q[t]['n']}" for t, metric, name in rows])
    b.tick_params(labelleft=False)
    b.spines["left"].set_visible(False)

    a.set_xlim(0, 0.56)
    a.set_xticks([0, 0.1, 0.2, 0.3, 0.4, 0.5])
    a.xaxis.set_minor_locator(NullLocator())
    a.set_xlabel("Score (CIDEr or accuracy)")
    for y, (t, metric, _) in zip(ys, rows):
        m = q[t][metric]
        own, other = m["real"], m["wrong_study"]
        a.plot([other, own], [y, y], color="#9E9E9E", lw=1.0, zorder=1)
        a.scatter([own], [y], s=24, color=BLUE, zorder=3)
        a.scatter([other], [y], s=34, facecolor="white", edgecolor=OTHER, linewidth=1.2, zorder=4)
        if own - other < 0.05:
            a.text(own + 0.016, y, f"{own:.3f} vs {other:.3f}", va="center", ha="left", fontsize=6.3)
        else:
            a.text(own + 0.016, y, f"{own:.3f}", va="center", ha="left", fontsize=6.3)
            value_label(a, other, y, f"{other:.3f}", dy=-6, va="top")   # below the point: the
            # connector runs to the right of it

    b.set_xlim(-0.09, 0.70)
    b.set_xticks([0, 0.1, 0.2, 0.3, 0.4, 0.5])
    b.xaxis.set_minor_locator(NullLocator())
    b.set_xlabel("Own − another scan (95% bootstrap CI)")
    b.axvline(0, color=MUTED, lw=0.6, ls=(0, (3, 2)), zorder=1)
    for y, (t, metric, _) in zip(ys, rows):
        m = q[t][metric]
        lo, hi = m["diff_95ci"]
        b.plot([lo, hi], [y, y], color=BLUE, lw=1.2, zorder=2)
        b.plot([lo, lo], [y - 0.16, y + 0.16], color=BLUE, lw=1.0, zorder=2)
        b.plot([hi, hi], [y - 0.16, y + 0.16], color=BLUE, lw=1.0, zorder=2)
        b.scatter([m["diff"]], [y], s=22, color=BLUE, zorder=3)
        b.text(hi + 0.022, y, f"{m['diff']:+.3f} ({lo:+.3f} to {hi:+.3f})", va="center", ha="left",
               fontsize=6.3)
    handles = [Line2D([], [], marker="o", ls="none", color=BLUE, ms=4.2, label="Subject's own scan"),
               Line2D([], [], marker="o", ls="none", mfc="white", mec=OTHER, mew=1.2, ms=5.0,
                      label="Another trial's scan")]
    a.legend(handles=handles, loc="center", bbox_to_anchor=(0.40, (ys[-1] - ylo) / (yhi - ylo)),
             labelspacing=0.3, handletextpad=0.3)
    fs.finish(fig, "quality_control", OUT, {a: "a", b: "b"}, [("row", [a, b], None)])


# ---------------------------------------------------------------------------
# Schematics (Figures 1-3). One data unit is 1 mm at final size; y is measured from the top.
# Component facts follow the code: events/*.py, deploy/homelab, deploy/mac.
# ---------------------------------------------------------------------------
ARROW = "#4D4D4D"
DASH = (0, (3, 2))
WHITE = "#FFFFFF"


class Canvas:
    def __init__(self, height_mm: float):
        self.h = height_mm
        self.fig = plt.figure(figsize=(fs.W_FULL, height_mm * fs.MM))
        self.ax = self.fig.add_axes([0, 0, 1, 1])
        self.ax.set_xlim(0, 183)
        self.ax.set_ylim(0, height_mm)
        self.ax.set_xticks([])
        self.ax.set_yticks([])
        self.ax.axis("off")

    def box(self, x0, y0, w, h, fc, ec, lw=0.7, ls="-", r=1.3, z=1):
        p = FancyBboxPatch((x0, self.h - y0 - h), w, h, boxstyle=f"round,pad=0,rounding_size={r}",
                          facecolor=fc, edgecolor=ec, linewidth=lw, linestyle=ls, zorder=z)
        self.ax.add_patch(p)
        return p

    def text(self, x, y, s, size=6, weight="normal", color=INK, ha="left", va="top", lh=1.3, z=4):
        return self.ax.text(x, self.h - y, s, fontsize=size, fontweight=weight, color=color, ha=ha, va=va,
                            linespacing=lh, zorder=z)

    def centre_on(self, t, cx, cy):
        """Move a text so that its rendered box is centred on (cx, cy) in mm (measured, not estimated)."""
        self.fig.canvas.draw()
        bb = t.get_window_extent(self.fig.canvas.get_renderer())
        w_px, h_px = self.fig.get_figwidth() * self.fig.dpi, self.fig.get_figheight() * self.fig.dpi
        mx, my = (bb.x0 + bb.x1) / 2 / w_px * 183, (h_px - (bb.y0 + bb.y1) / 2) / h_px * self.h
        px, py = t.get_position()
        t.set_position((px + (cx - mx), py - (cy - my)))

    def labelled_box(self, x0, y0, w, h, title, body="", fc=GREY_FILL, ec=GREY, tsize=6.5, bsize=5.8):
        """Rounded box with a bold title and a body block centred in the space below it."""
        self.box(x0, y0, w, h, fc, ec)
        cx = x0 + w / 2
        self.text(cx, y0 + 1.5, title, size=tsize, weight="bold", color=ec, ha="center", va="top")
        if body:
            free = h - 6.2 - 1.2
            t = self.text(cx, y0 + 6.2 + free / 2, body, size=bsize, ha="center", va="center", lh=1.25)
            self.centre_on(t, cx, y0 + 6.2 + free / 2)

    def arrow(self, p1, p2, double=False, color=ARROW, lw=0.7, ls="-", ms=7, z=2):
        a = FancyArrowPatch((p1[0], self.h - p1[1]), (p2[0], self.h - p2[1]),
                            arrowstyle="<|-|>" if double else "-|>", mutation_scale=ms, color=color,
                            linewidth=lw, linestyle=ls, shrinkA=0, shrinkB=0, zorder=z)
        self.ax.add_patch(a)
        return a

    def route(self, pts, double=False, head_at_start=False, **kw):
        """Orthogonal connector; the arrow head is on the last leg, optionally also on the first."""
        for p, q in zip(pts[:-2], pts[1:-1]):
            self.ax.plot([p[0], q[0]], [self.h - p[1], self.h - q[1]], color=kw.get("color", ARROW),
                         lw=kw.get("lw", 0.7), ls=kw.get("ls", "-"), solid_capstyle="butt", zorder=2)
        self.arrow(pts[-2], pts[-1], double=double, **kw)
        if head_at_start:
            self.arrow(pts[1], pts[0], **kw)

    def note(self, x, y, s, ha="left", color=MUTED, size=6, weight="normal", va="top"):
        return self.text(x, y, s, size=size, color=color, ha=ha, va=va, weight=weight, lh=1.32)


# ---------------------------------------------------------------------------
# Figure 1 - system architecture
# ---------------------------------------------------------------------------
def fig_architecture():
    c = Canvas(126)
    for fc, ec, label, x in [(BLUE_FILL, BLUE, "Kafka topic", 3),
                             (ORANGE_FILL, ORANGE, "Spark Structured Streaming job", 27),
                             (GREEN_FILL, GREEN, "GPU worker", 77),
                             (GREY_FILL, GREY, "storage, consumer or plain-Python service", 96)]:
        c.box(x, 3.9, 3.2, 2.2, fc, ec, lw=0.6, r=0.4, z=3)
        c.text(x + 4.3, 5.0, label, size=6, color=MUTED, va="center")

    y0, hh, ym = 13, 32, 30.5                      # main row and its centre line
    # ingest
    c.labelled_box(3, y0, 20, hh, "NSD replay", "replays NSD\ntest trials\nas uploads\n\n8 subjects\n21,118 scans\n64,351 requests\n4 tasks")
    c.labelled_box(26.5, 25, 13, 11, "uploads", "4 partitions", BLUE_FILL, BLUE, bsize=5.6)
    c.labelled_box(43, y0, 22, hh, "Validator", "5 checks: format,\ntask, model, scan,\nitem\n\nStudyUploaded,\nStudyValidated or\nStudyRejected",
                   ORANGE_FILL, ORANGE)
    # the event log is the spine
    c.box(71, y0, 22, 71, BLUE_FILL, BLUE)
    c.text(72.5, y0 + 1.6, "study.events", size=6.5, weight="bold", color=BLUE, va="top")
    c.text(72.5, y0 + 6.0, "Kafka event log\n4 partitions\nkey = request_id\n17 event types\nper-study order\ncausation links",
           size=5.8, va="top", lh=1.25)
    c.text(72.5, 51, "Written by\nvalidator,\norchestrator,\nworkers,\nlake writer,\nreview app\n\nRead by\norchestrator,\nlake writer",
           size=5.8, va="top", lh=1.25, color=MUTED)
    # control plane
    c.labelled_box(101, y0, 27, hh, "Orchestrator", "Spark Structured\nStreaming\napplyInPandasWithState\n\nstate machine per study:\nretries, dead letters,\nreview",
                   ORANGE_FILL, ORANGE)
    c.labelled_box(132, 25, 15, 11, "draft.jobs", "4 partitions", BLUE_FILL, BLUE, bsize=5.6)
    c.labelled_box(151, y0, 26, hh, "GPU worker", "MindLLM\nfMRI encoder +\nVicuna-7B\n\nsubject-aware batches\noffsets committed\nafter publishing",
                   GREEN_FILL, GREEN)
    c.labelled_box(101, 52, 27, 20, "study.state", "compacted, 4 partitions\nlatest state per study\nread by workers and\nthe lake writer",
                   BLUE_FILL, BLUE)
    c.labelled_box(131, 52, 20, 20, "Retry relay", "draft.retry.5s,\ndraft.retry.30s\nheld until due,\nthen resent")

    # main row
    for p, q in [((23, ym), (26.5, ym)), ((39.5, ym), (43, ym)), ((65, ym), (71, ym)),
                 ((128, ym), (132, ym)), ((147, ym), (151, ym))]:
        c.arrow(p, q)
    c.arrow((93, ym), (101, ym), double=True)
    # state and retries
    c.arrow((112, 45), (112, 52))
    c.note(113.5, 48.5, "snapshots", va="center")
    c.arrow((127, 45), (133, 52))
    c.note(134, 46.4, "retries", ha="center", va="center")
    c.arrow((141, 52), (141, 36))
    c.note(142.5, 44, "due jobs", va="center")
    # outcome events return to the log
    c.route([(160, 45), (160, 76), (93, 76)])
    c.note(127, 78.2, "DraftStarted · DraftGenerated · DraftFailed", ha="center", va="center")
    # read models
    c.labelled_box(71, 90, 38, 20, "Lake writer", "Spark Structured Streaming\nMERGEs into Delta tables\npublishes DraftStored", ORANGE_FILL, ORANGE)
    c.labelled_box(115, 90, 30, 20, "Review app", "approve, edit or reject\na draft; requeue a study\ntoken-gated web app")
    c.labelled_box(151, 90, 26, 20, "Accounting gate", "replay log and Delta\ntables: one report,\ndead letter, or pending\nreview per request")
    c.arrow((83, 84), (83, 90), double=True)
    c.note(84.5, 87, "events, state, dlq in;\nDraftStored out", va="center")
    c.route([(120, 90), (120, 82.5), (93, 82.5)])
    c.note(121.5, 86.2, "review decisions", va="center")
    # delta lake
    c.box(3, 116, 174, 8, GREY_FILL, GREY)
    c.text(5, 120, "Delta Lake read models", size=6.5, weight="bold", color=GREY, va="center")
    for i, name in enumerate(["events", "reports", "pending_drafts", "study_status", "dead_letters", "reviews", "dlq"]):
        x = 41 + i * 19.4
        c.box(x, 117.6, 18, 4.8, WHITE, "#B5B0A6", lw=0.5, r=0.5, z=3)
        c.text(x + 9, 120, name, size=5.8, ha="center", va="center", z=4)
    c.arrow((91, 110), (91, 116))                 # lake writer merges into the tables
    c.note(92.5, 113, "MERGE", va="center")
    for x in (130, 165.5):                        # review app and accounting gate read them
        c.arrow((x, 116), (x, 110))
        c.note(x + 1.5, 113, "read models", va="center")
    fs.finish(c.fig, "fig1_system_architecture", OUT,
              schematic_exemption="single-canvas schematic: free-positioned boxes, no comparable plot areas")


# ---------------------------------------------------------------------------
# Figure 2 - study lifecycle
# ---------------------------------------------------------------------------
def fig_lifecycle():
    c = Canvas(90)
    y0, hh, ym = 20, 10, 25                     # main row
    main = [("NEW", 3, 13, BLUE_FILL, BLUE, ""), ("UPLOADED", 28, 18, BLUE_FILL, BLUE, ""),
            ("QUEUED", 58, 16, BLUE_FILL, BLUE, ""), ("GENERATING", 86, 20, ORANGE_FILL, ORANGE, "attempts 0 · 1 · 2"),
            ("GENERATED", 118, 20, BLUE_FILL, BLUE, ""), ("COMPLETED", 150, 22, GREEN_FILL, GREEN, "")]
    for title, x, w, fc, ec, body in main:
        c.labelled_box(x, y0, w, hh, title, body, fc, ec, tsize=6.3, bsize=5.6)
    for (x1, x2), label in zip([(16, 28), (46, 58), (74, 86), (106, 118), (138, 150)],
                               ["StudyUploaded", "StudyValidated", "DraftStarted", "DraftGenerated", "DraftStored"]):
        c.arrow((x1, ym), (x2, ym))
        c.note((x1 + x2) / 2, 16.6, label, ha="center", va="center")
    # retry loop
    c.labelled_box(65, 46, 22, 13, "RETRY_WAIT", "5 s / 30 s backoff", GREY_FILL, GREY, tsize=6.3, bsize=5.6)
    c.route([(89, 30), (89, 37.5), (76, 37.5), (76, 46)])
    c.route([(82, 46), (82, 41.5), (93, 41.5), (93, 30)])
    c.note(80.5, 35.3, "retryable failure", ha="center", va="center")
    c.note(88.5, 43.6, "next attempt", ha="center", va="center")
    # review
    c.labelled_box(118, 46, 20, 13, "NEEDS_REVIEW", "approve, edit,\nreject or requeue", PURPLE_FILL, PURPLE, tsize=6.3, bsize=5.6)
    c.route([(106, 32.5), (110, 32.5), (110, 37.5), (122, 37.5), (122, 46)])
    c.note(117, 35.3, "review flag", ha="center", va="center")
    c.arrow((132, 46), (132, 30))
    c.note(133.5, 38, "approve or edit", va="center")
    # requeue, from NEEDS_REVIEW and from DEAD
    c.route([(138, 52.5), (178, 52.5), (178, 9), (66, 9), (66, 20)], ls=DASH)
    c.ax.plot([150, 178], [c.h - 68, c.h - 68], color=ARROW, lw=0.7, ls=DASH, zorder=2)
    c.note(122, 6.6, "StudyRequeued (at most 3 times)", ha="center", va="center")
    # terminal band
    c.box(4, 64, 146, 8, RED_FILL, RED)
    c.text(7, 68, "DEAD", size=6.5, weight="bold", color=RED, va="center")
    c.text(19, 68, "rejected by validation · permanent failure or retries exhausted · review rejected", size=5.8, va="center")
    c.arrow((9.5, 30), (9.5, 64))
    c.arrow((37, 30), (37, 64))
    c.note(38.5, 40, "StudyRejected", va="center")
    c.arrow((100, 30), (100, 64))
    c.note(101.5, 42, "permanent failure\nor 3 attempts used", va="center")
    c.arrow((128, 59), (128, 64))
    c.note(129.5, 61.5, "reject", va="center")
    # dead-letter queue
    c.labelled_box(126, 77, 32, 8, "study.dlq", "", RED_FILL, RED, tsize=6.3)
    c.arrow((142, 72), (142, 77), ls=DASH, color=RED)
    c.note(143.5, 74.5, "dead-letter record", va="center", color=RED)
    c.arrow((121.5, 81), (126, 81), ls=DASH, color=RED)
    c.note(120, 81, "An illegal event in any state changes\nnothing: it produces TransitionRejected\nand a record in study.dlq", ha="right", va="center", color=RED)
    c.note(4, 81, "Re-sent uploads and duplicate drafts\nare counted as benign repeats\nand change nothing.", va="center")
    fs.finish(c.fig, "fig2_lifecycle", OUT,
              schematic_exemption="single-canvas schematic: free-positioned boxes, no comparable plot areas")


# ---------------------------------------------------------------------------
# Figure 3 - deployment topology
# ---------------------------------------------------------------------------
def fig_deployment():
    c = Canvas(92)
    c.box(3, 3, 115, 67, "#FAFAF8", "#8C8C8C", lw=0.7, r=1.6)
    c.note(6, 4.6, "Homelab · Linux · Docker Compose · CPU only", weight="bold", size=7)
    c.box(131, 3, 49, 67, "#F6FAF7", GREEN, lw=0.7, r=1.6)
    c.note(134, 4.6, "Mac · Apple Silicon · MPS", weight="bold", size=7, color=GREEN)

    c.labelled_box(7, 14, 54, 20, "Spark control plane", "validator · orchestrator · lake writer\nthree Structured Streaming jobs",
                   ORANGE_FILL, ORANGE)
    c.labelled_box(66, 14, 48, 20, "Kafka 4.1 (KRaft)", "EXTERNAL listener on the tailnet,\nport 29092", BLUE_FILL, BLUE)
    c.arrow((61, 24), (66, 24), double=True)
    c.note(63.5, 11.4, "events", ha="center", va="center")
    c.labelled_box(7, 40, 54, 16, "State on local disk", "lake_events/: Delta tables, checkpoints\nstore/: scans, manifest, prompts\nruns/: replay logs")
    c.arrow((34, 34), (34, 40))
    c.note(35.5, 37, "writes tables and checkpoints", va="center")
    c.labelled_box(66, 40, 48, 16, "Plain-Python services", "retry relay · review app (token-gated)\nstatic site (nginx)")
    c.arrow((90, 40), (90, 34), double=True)
    c.note(91.5, 37, "review events · due retries", va="center")
    c.box(7, 60, 43, 7, GREY_FILL, GREY)
    c.text(28.5, 63.5, "One-off jobs (tools profile)\nreplay producer · accounting gate", size=5.8, ha="center", va="center", lh=1.25)

    c.labelled_box(135, 14, 41, 30, "MindLLM GPU worker",
                   "fMRI encoder + Vicuna-7B\nruns on MPS\n\nconsumes draft.jobs,\npublishes outcome events,\ncommits after publishing", GREEN_FILL, GREEN)
    c.box(135, 48, 41, 8, GREY_FILL, GREY)
    c.text(155.5, 52, "LaunchAgent: starts at login,\nrestarts on crash", size=5.8, ha="center", va="center", lh=1.25)
    c.box(135, 60, 41, 8, GREY_FILL, GREY)
    c.text(155.5, 64, "Local copy of store/\n(scans, prompts)", size=5.8, ha="center", va="center", lh=1.25)

    # the Mac joins the same broker over the tailnet
    c.arrow((114, 24), (135, 24), double=True, color=GREEN, lw=1.0)
    c.note(124.5, 21.6, "tailnet", ha="center", va="center", color=GREEN)
    # the scan store is copied to the Mac and kept in step
    c.route([(56, 56), (56, 84), (155.5, 84), (155.5, 68)], double=True, ls=DASH)
    c.note(105, 86.4, "rsync: the Mac pushes its catalog to the homelab; new uploads are relayed back every 5 s",
           ha="center", va="center")
    # reviewer
    c.labelled_box(66, 74, 48, 8, "Reviewer's browser", "", GREY_FILL, GREY, tsize=6.3)
    c.arrow((90, 74), (90, 56))
    c.note(91.5, 63, "HTTPS · token-gated", va="center")
    fs.finish(c.fig, "fig3_deployment", OUT,
              schematic_exemption="single-canvas schematic: free-positioned boxes, no comparable plot areas")


FIGURES = {"fig1_system_architecture": fig_architecture, "fig2_lifecycle": fig_lifecycle,
           "fig3_deployment": fig_deployment,
           "batching": fig_batching, "capacity_1gpu": fig_capacity_1gpu, "capacity_2gpu": fig_capacity_2gpu,
           "load_sweep": fig_load, "stage_breakdown": fig_stages, "quality_control": fig_quality}


def main():
    global RAW
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--only", nargs="*", default=None, help="figure names to draw (default: all)")
    ap.add_argument("--raw-root", default=None, help="bench/out directory holding per-request events.parquet")
    a = ap.parse_args()
    if a.raw_root:
        RAW = Path(a.raw_root).resolve()
    fs.use_style()
    fs.QA_DIR = OUT / "qa"
    OUT.mkdir(parents=True, exist_ok=True)
    for name in a.only or FIGURES:
        FIGURES[name]()


if __name__ == "__main__":
    main()
