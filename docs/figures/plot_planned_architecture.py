"""NeuroStream target architecture diagram (plan sections 4-6).

Draws the full hypothetical streaming stack: replay producer, Kafka topics,
Spark Structured Streaming, persistent GPU worker, MinIO/Delta storage, the
dead-letter path, and the consumers. Components are color-coded by status:
the MindLLM inference path is what the Phase 0 go/no-go validated (blue);
everything else is still to build (orange); external/read-only assets are
dashed gray; the failure path is red.
"""

from pathlib import Path

import matplotlib
matplotlib.use("Agg")

import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch, Rectangle

BLUE = "#0072B2"
ORANGE = "#E69F00"
GREEN = "#009E73"
GRAY = "#666666"
RED = "#C0392B"
SLATE = "#5B6B7A"
ARROW = "#4A5560"

FACE_BLUE = "#DCEAF5"
FACE_ORANGE = "#FDF3E3"
FACE_SLATE = "#EDF1F5"
FACE_DLQ = "#FBEAE8"
FACE_BAND = "#F1EDE4"
EDGE_COMP = "#B8B2A6"

REPO = Path(__file__).resolve().parents[2]
OUT = REPO / "plots" / "0000-architecture" / "figures"


def rbox(ax, x, y, w, h, face, edge, lw=1.3, ls="-", rounding=1.4, zorder=2):
    ax.add_patch(FancyBboxPatch(
        (x, y), w, h,
        boxstyle=f"round,pad=0,rounding_size={rounding}",
        facecolor=face, edgecolor=edge, linewidth=lw, linestyle=ls, zorder=zorder))


def panel(ax, x, y, w, h, title, lines, face, edge, lw=1.3, ls="-",
          tfs=9, lfs=7.5, tag=None):
    rbox(ax, x, y, w, h, face, edge, lw=lw, ls=ls)
    top = y + h
    ax.text(x + w / 2, top - 2.4, title, ha="center", va="center",
            fontsize=tfs, fontweight="bold", color="#1A1A1A", zorder=3)
    ty = top - 4.9
    for line in lines:
        ax.text(x + w / 2, ty, line, ha="center", va="center",
                fontsize=lfs, color="#333333", zorder=3)
        ty -= 2.15
    if tag:
        ax.text(x + w / 2, y + 1.6, tag, ha="center", va="center",
                fontsize=6.2, style="italic", color=edge, zorder=3)


def topic(ax, x, y, w, h, name, face=ORANGE, tc="white", cap="KAFKA TOPIC",
          name_fs=8, name_y=None, cap_y=None):
    rbox(ax, x, y, w, h, face, face, lw=0.8, rounding=1.0)
    ax.text(x + w / 2, cap_y if cap_y else y + h - 2.6, cap, ha="center",
            va="center", fontsize=5.8, color=tc, alpha=0.9, zorder=3)
    ny = name_y if name_y else y + h / 2 - 1.2
    ax.text(x + w / 2, ny, name, ha="center", va="center", fontsize=name_fs,
            fontweight="bold", color=tc, zorder=3)


def elbow(ax, pts, color=ARROW, lw=1.15, ls="-", head=True):
    xs = [p[0] for p in pts]
    ys = [p[1] for p in pts]
    ax.plot(xs, ys, color=color, lw=lw, ls=ls, solid_capstyle="round",
            zorder=1)
    if head:
        ax.add_patch(FancyArrowPatch(
            pts[-2], pts[-1], arrowstyle="-|>", mutation_scale=11,
            color=color, lw=lw, linestyle=ls, shrinkA=0, shrinkB=0, zorder=1))


def alabel(ax, x, y, s, rot=0, ha="left", va="center", fs=6.5, color="#4A5560"):
    ax.text(x, y, s, rotation=rot, ha=ha, va=va, fontsize=fs, color=color,
            zorder=3)


def save(fig, out, stem):
    out.mkdir(parents=True, exist_ok=True)
    for ext in ("svg", "pdf", "png"):
        p = out / f"{stem}.{ext}"
        fig.savefig(p, dpi=180 if ext == "png" else None,
                    bbox_inches="tight", facecolor="white")


def main():
    plt.rcParams.update({
        "font.size": 9, "svg.fonttype": "none", "pdf.fonttype": 42,
        "axes.spines.top": False, "axes.spines.right": False})

    fig, ax = plt.subplots(figsize=(18, 10.8), constrained_layout=True)
    ax.set_xlim(0, 180)
    ax.set_ylim(0, 108)
    ax.axis("off")

    # ---- top band: request path, left to right ---------------------------
    panel(ax, 2, 78, 24, 18, "HF research assets",
          ["pinned revisions (code · ckpt · data)",
           "MindLLM ckpt · Vicuna-7B",
           "NSD subject 1 · COCO caption refs"],
          "white", GRAY, ls=(0, (4, 2)))
    panel(ax, 28, 78, 24, 18, "Offline audit &\nfeature packaging",
          ["subject h5 audit done",
           "rep-averaging: 3 trials → 1 image request",
           "feature shards + manifests"],
          FACE_ORANGE, ORANGE)
    panel(ax, 56, 78, 18, 18, "Replay producer",
          ["deterministic replay of NSD trials",
           "arrival rates 0.25×–1.5× capacity",
           "replays labeled, ≠ new samples"],
          FACE_ORANGE, ORANGE)
    topic(ax, 78, 81, 14, 12, "brain.requests")
    panel(ax, 96, 78, 26, 18, "Spark Structured Streaming",
          ["schema validation · metadata joins",
           "dispatch to inference topic",
           "per-query checkpoints (scratch)",
           "rate control (backpressure)"],
          FACE_ORANGE, ORANGE)
    topic(ax, 125, 81, 16, 12, "brain.inference.requests", name_fs=6.8)
    panel(ax, 144, 78, 34, 18, "Persistent GPU worker",
          ["MindLLM loaded once per worker",
           "feature fetch → brain encoder → Vicuna-7B",
           "bounded batches · explicit OOM handling",
           "per-stage timings · CUDA-synced"],
          FACE_BLUE, BLUE, lw=1.8,
          tag="validated end-to-end — go/no-go job 25690441")

    for x0, x1 in ((26, 28), (52, 56), (74, 78), (92, 96), (122, 126), (140, 144)):
        elbow(ax, [(x0, 87), (x1, 87)])

    # ---- middle band: result path, right to left -------------------------
    topic(ax, 148, 49, 14, 12, "brain.results")
    panel(ax, 118, 46, 26, 18, "Spark result ingestion",
          ["dedupe on result key",
           "idempotent Delta MERGE upsert",
           "failure ledger · reconciles every request"],
          FACE_ORANGE, ORANGE)
    panel(ax, 2, 46, 28, 18, "Offline quality evaluation",
          ["BLEU-2/3/4 · METEOR · ROUGE-L",
           "CIDEr · SPICE",
           "negative controls: shuffled maps"],
          FACE_SLATE, SLATE)
    panel(ax, 36, 46, 28, 18, "Latency & throughput analytics",
          ["p50 / p95 / p99 latency · consumer lag",
           "tokens/s · GPU util · queue depth"],
          FACE_SLATE, SLATE)
    panel(ax, 68, 46, 32, 18, "Streamlit dashboard",
          ["queue health · success / failure",
           "latency distributions · per task / subject"],
          FACE_SLATE, SLATE)

    elbow(ax, [(156, 78), (156, 61)])
    alabel(ax, 154.6, 69.5, "captions + timings", ha="right")
    elbow(ax, [(148, 55), (144, 55)])

    # ---- bottom band: object store ---------------------------------------
    rbox(ax, 2, 10, 176, 28, FACE_BAND, "#8D8577", lw=1.3)
    ax.text(4, 35.4, "MinIO object store — s3://brainlake", ha="left",
            va="center", fontsize=9, fontweight="bold", color="#4A4438",
            zorder=3)
    comps = [
        (8, 22, "checkpoints/", ["spark query state"]),
        (33, 23, "source/", ["pinned research assets"]),
        (59, 27, "features/", ["immutable shards", "schema ver + checksums"]),
        (89, 23, "manifests/", ["subject/trial/task · splits"]),
        (115, 21, "evaluation/", ["references — never", "inference inputs"]),
        (139, 37, "tables/", ["predictions · metrics (Delta)"]),
    ]
    for cx, cw, ct, cl in comps:
        rbox(ax, cx, 15, cw, 16, "white", EDGE_COMP, lw=0.9, rounding=0.8)
        ax.text(cx + cw / 2, 28.2, ct, ha="center", va="center",
                fontsize=7.5, fontweight="bold", color="#3E3A30", zorder=3)
        ty = 25.2
        for line in cl:
            ax.text(cx + cw / 2, ty, line, ha="center", va="center",
                    fontsize=6.4, color="#5C574B", zorder=3)
            ty -= 2.0

    elbow(ax, [(33, 78), (33, 38)])
    alabel(ax, 31.6, 58, "writes: shards · manifests · eval refs", rot=90,
           ha="center")
    elbow(ax, [(168, 38), (168, 78)])
    alabel(ax, 169.6, 58, "feature fetch", rot=90, ha="left")
    elbow(ax, [(136, 46), (136, 42.5), (148, 42.5), (148, 38)])
    alabel(ax, 149.5, 41, "Delta MERGE commit", ha="left")

    # consumers read tables + evaluation references via one bus
    elbow(ax, [(58, 38), (58, 42)], head=False)
    ax.plot([16, 31], [42, 42], color=ARROW, lw=1.15, zorder=1)
    ax.plot([35, 86], [42, 42], color=ARROW, lw=1.15, zorder=1)
    for bx in (16, 50, 84):
        elbow(ax, [(bx, 42), (bx, 46)])
    alabel(ax, 60, 40.3, "reads: tables · references", fs=6.2)

    # ---- dead-letter path -------------------------------------------------
    topic(ax, 96, 64, 20, 12, "brain.dlq", face=FACE_DLQ, tc="#8E2A20",
          cap="KAFKA TOPIC · DLQ", name_y=71.6, cap_y=74.0)
    ax.text(106, 68.8, "invalid schema · missing feature", ha="center",
            va="center", fontsize=6.2, color="#8E2A20", zorder=3)
    ax.text(106, 67.2, "exhausted retries · OOM", ha="center", va="center",
            fontsize=6.2, color="#8E2A20", zorder=3)
    ax.text(106, 65.6, "dashed → replay after correction", ha="center",
            va="center", fontsize=6.2, color="#8E2A20", zorder=3)
    elbow(ax, [(106, 78), (106, 76)])
    elbow(ax, [(146, 78), (146, 68.5), (116, 68.5)])
    elbow(ax, [(96, 71.5), (91, 71.5), (91, 81)], ls=(0, (3, 2)))

    # ---- identity & semantics card ----------------------------------------
    rbox(ax, 38, 65, 50, 12, "white", "#9AA5AE", lw=1.0, rounding=1.0)
    ax.text(63, 75.4, "identity & semantics", ha="center", va="center",
            fontsize=7.5, fontweight="bold", color="#2F3A42", zorder=3)
    note_lines = [
        "logical_request_id = hash(dataset_rev, subject, trial,",
        "  task, prompt_ver, feature_schema) — retries keep it, attempt_id changes",
        "result key = (experiment_id, logical_request_id, model_revision)",
        "partition by request key, not subject → no hot partitions",
        "at-least-once delivery → no duplicate logical results",
    ]
    ty = 73.2
    for line in note_lines:
        ax.text(40, ty, line, ha="left", va="center", fontsize=6.4,
                color="#3C4650", zorder=3)
        ty -= 1.75

    # ---- legend ------------------------------------------------------------
    items = [
        (2, FACE_BLUE, BLUE, "-", "validated — Phase 0 go/no-go (job 25690441)"),
        (52, FACE_ORANGE, ORANGE, "-", "to build — Phases 1–3"),
        (92, "white", GRAY, (0, (4, 2)), "external / read-only"),
        (126, FACE_DLQ, RED, "-", "failure path"),
    ]
    for lx, lf, le, lls, label in items:
        ax.add_patch(Rectangle((lx, 100.8), 3.4, 2.4, facecolor=lf,
                               edgecolor=le, lw=1.2, linestyle=lls, zorder=3))
        ax.text(lx + 4.6, 102, label, ha="left", va="center", fontsize=7.5,
                color="#333333", zorder=3)

    fig.suptitle(
        "NeuroStream — target streaming architecture · "
        "fMRI→text with MindLLM · Kafka + Spark Structured Streaming + MinIO/Delta · "
        "plan §4–§6",
        fontsize=11.5, fontweight="bold", y=0.995)
    fig.text(0.5, 0.030,
             "Blue = validated in the Phase 0 go/no-go (job 25690441: official evaluation path on real "
             "subject-1 data, 8-batch proof). Orange = to build, Phases 1–3. Dashed = external/read-only. Red = failure path.",
             ha="center", fontsize=7, color="#444444")
    fig.text(0.5, 0.012,
             "Streaming is simulated: historical NSD trials replayed at controlled rates and labeled as replays — never live scanner "
             "input. Caption/answer references stay in evaluation/ and never enter inference inputs. At-least-once delivery with "
             "idempotent results; per-stage timings CUDA-synchronized.",
             ha="center", fontsize=7, color="#444444")

    save(fig, OUT, "architecture")
    plt.close(fig)


if __name__ == "__main__":
    main()
