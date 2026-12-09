"""NeuroStream as-built architecture diagram.

Draws the event-driven pipeline described in README section 1: replay
producer, Kafka topics, the validator/orchestrator/lake-writer Spark jobs,
batched MindLLM GPU workers, the Delta Lake tables and the consumers.

Color code: blue = Kafka topic, orange = Spark Structured Streaming job,
green = GPU worker, slate = storage / consumer, red = failure path.
"""

from pathlib import Path

import matplotlib
matplotlib.use("Agg")

import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch, Rectangle

BLUE = "#0072B2"
ORANGE = "#E69F00"
GREEN = "#009E73"
SLATE = "#5B6B7A"
RED = "#C0392B"

FACE_BLUE = "#DCEAF5"
FACE_ORANGE = "#FDF3E3"
FACE_GREEN = "#DFF2EC"
FACE_SLATE = "#EDF1F5"
FACE_RED = "#FBEAE8"
FACE_NOTE = "#F7F3E8"
EDGE_NOTE = "#B8B2A6"

ARROW = "#4A5560"
INK = "#1A1A1A"
BODY = "#333333"
MUTED = "#5C6670"

REPO = Path(__file__).resolve().parents[2]
OUT = REPO / "docs" / "figures"


def rbox(ax, x, y, w, h, face, edge, lw=1.3, ls="-", rounding=1.2, z=2):
    ax.add_patch(FancyBboxPatch(
        (x, y), w, h,
        boxstyle=f"round,pad=0,rounding_size={rounding}",
        facecolor=face, edgecolor=edge, linewidth=lw, linestyle=ls, zorder=z))


def card(ax, x, y, w, h, title, lines, face, edge, lw=1.3, tfs=9.0,
         lfs=7.0, tag=None, title_color=INK, line_color=BODY, z=2):
    rbox(ax, x, y, w, h, face, edge, lw=lw, z=z)
    ax.text(x + w / 2, y + h - 3.0, title, ha="center", va="center",
            fontsize=tfs, fontweight="bold", color=title_color, zorder=z + 1)
    ty = y + h - 7.1
    for line in lines:
        ax.text(x + w / 2, ty, line, ha="center", va="center",
                fontsize=lfs, color=line_color, zorder=z + 1)
        ty -= 2.7
    if tag:
        ax.text(x + w / 2, y + 1.8, tag, ha="center", va="center",
                fontsize=6.0, style="italic", color=edge, zorder=z + 1)


def topic(ax, x, y, w, h, name, sub=None, face=FACE_BLUE, edge=BLUE,
          name_fs=7.8, sub_fs=6.0, lw=1.2, z=3):
    rbox(ax, x, y, w, h, face, edge, lw=lw, z=z)
    if sub:
        ax.text(x + w / 2, y + h - 3.4, name, ha="center", va="center",
                fontsize=name_fs, fontweight="bold", color=BLUE, zorder=z + 1)
        ax.text(x + w / 2, y + 3.2, sub, ha="center", va="center",
                fontsize=sub_fs, color=MUTED, zorder=z + 1)
    else:
        ax.text(x + w / 2, y + h / 2, name, ha="center", va="center",
                fontsize=name_fs, fontweight="bold", color=BLUE, zorder=z + 1)


def arrow(ax, pts, color=ARROW, lw=1.2, ls="-", ms=10, z=1):
    xs = [p[0] for p in pts]
    ys = [p[1] for p in pts]
    ax.plot(xs, ys, color=color, lw=lw, ls=ls, solid_capstyle="round",
            solid_joinstyle="round", zorder=z)
    ax.add_patch(FancyArrowPatch(
        pts[-2], pts[-1], arrowstyle="-|>", mutation_scale=ms,
        color=color, lw=lw, linestyle=ls, shrinkA=0, shrinkB=0, zorder=z))


def label(ax, x, y, s, fs=6.2, color=MUTED, ha="left", va="center", rot=0,
          style="normal", weight="normal", z=4):
    ax.text(x, y, s, fontsize=fs, color=color, ha=ha, va=va, rotation=rot,
            style=style, fontweight=weight, zorder=z)


def main():
    plt.rcParams.update({
        "font.size": 9,
        "svg.fonttype": "none",
        "pdf.fonttype": 42,
        "axes.spines.top": False,
        "axes.spines.right": False,
    })

    fig, ax = plt.subplots(figsize=(20, 13.6))
    fig.subplots_adjust(left=0.01, right=0.99, top=0.93, bottom=0.055)
    ax.set_xlim(0, 200)
    ax.set_ylim(0, 136)
    ax.axis("off")

    # ---------------------------------------------------------------- producers
    card(ax, 2, 104, 26, 20, "Replay producer",
         ["pipeline/replay.py", "NSD test split · 8 subjects",
          "21k scans · 64k requests", "replayed, labeled"],
         "white", SLATE)
    label(ax, 2, 126.2, "PRODUCERS", fs=6.4, color=SLATE, weight="bold")

    topic(ax, 32, 109, 15, 10, "uploads", "4p")
    card(ax, 51, 104, 25, 20, "Validator", [
        "Spark Structured Streaming", "schema · manifest · sha256",
        "emits StudyUploaded,", "StudyValidated / Rejected"],
        FACE_ORANGE, ORANGE, lfs=6.6)

    # ------------------------------------------------------------ event log hub
    topic(ax, 80, 78, 30, 48, "study.events", None, name_fs=11, lw=1.9)
    label(ax, 95, 115.4, "event log", fs=6.8, color=MUTED, ha="center")
    label(ax, 95, 110.8, "4 partitions · key = request_id", fs=6.2,
          color=MUTED, ha="center")
    label(ax, 95, 107.0, "per-study ordering", fs=6.2, color=MUTED, ha="center")
    label(ax, 95, 98.6, "StudyUploaded → StudyValidated", fs=5.8,
          color=MUTED, ha="center")
    label(ax, 95, 95.0, "→ DraftRequested → DraftStarted", fs=5.8,
          color=MUTED, ha="center")
    label(ax, 95, 91.4, "→ DraftGenerated → DraftStored", fs=5.8,
          color=MUTED, ha="center")
    label(ax, 95, 85.6, "JSON envelope + schema", fs=5.8,
          color=MUTED, ha="center")

    # --------------------------------------------------------------- processing
    card(ax, 116, 104, 28, 20, "Orchestrator", [
        "Spark · stateful", "applyInPandasWithState",
        "lifecycle · retries", "state · DLQ · review"],
        FACE_ORANGE, ORANGE, lfs=6.6)

    topic(ax, 150, 109, 14, 10, "draft.jobs", "4p")
    card(ax, 170, 102, 28, 26, "GPU workers", [
        "MindLLM", "fMRI encoder + Vicuna-7B", "batched generate",
        "idempotent", "offset after publish"],
        FACE_GREEN, GREEN, lfs=6.5)

    topic(ax, 170, 84, 28, 10, "study.state", "compacted · latest state")
    arrow(ax, [(184, 94), (184, 102)], ls=(0, (3, 2)), lw=1.0)
    label(ax, 185.6, 98, "check", fs=5.5, ha="left")

    # ------------------------------------------------------------------ arrows
    arrow(ax, [(28, 114), (32, 114)])
    arrow(ax, [(47, 114), (51, 114)])
    arrow(ax, [(76, 114), (80, 114)])
    arrow(ax, [(110, 118), (116, 118)])
    arrow(ax, [(116, 110), (110, 110)])
    arrow(ax, [(144, 114), (150, 114)])
    arrow(ax, [(164, 114), (170, 114)])

    # worker -> event log: loop over the top, clear of every job
    arrow(ax, [(176, 128), (176, 132), (88, 132), (88, 126)])
    label(ax, 132, 133.4,
          "DraftStarted · DraftGenerated · DraftFailed",
          fs=6.4, ha="center")

    # ------------------------------------------------------------------ retries
    rbox(ax, 116, 88, 16, 9, FACE_RED, RED, lw=1.2)
    label(ax, 124, 94.0, "study.dlq", fs=7.0, color=RED, ha="center",
          weight="bold")
    label(ax, 124, 90.6, "refused · dead", fs=5.6, color=RED, ha="center")

    topic(ax, 136, 88, 22, 9, "draft.retry.5s", "and .30s · 1p",
          name_fs=7.4, sub_fs=5.8)

    card(ax, 152, 58, 14, 13, "Retry relay", ["holds until", "not_before"],
         FACE_ORANGE, ORANGE, tfs=7.2, lfs=5.9)

    arrow(ax, [(126, 104), (126, 97)])
    arrow(ax, [(140, 104), (140, 97)])
    arrow(ax, [(155, 88), (155, 71)])
    arrow(ax, [(163, 71), (163, 109)], ls=(0, (3, 2)), lw=1.1)
    label(ax, 164.8, 91, "re-queue", fs=5.4, rot=90, ha="left")

    # -------------------------------------------------------------- state machine
    card(ax, 2, 56, 74, 32,
         "Study lifecycle — one state machine per study",
         ["UPLOADED → VALIDATED → QUEUED → GENERATING → GENERATED → COMPLETED",
          "RETRY_WAIT 5 s / 30 s · DEAD · NEEDS_REVIEW",
          "illegal or duplicate events → TransitionRejected → DLQ",
          "review decisions are events too: approve · edit · reject · requeue"],
         FACE_NOTE, EDGE_NOTE, tfs=8.2, lfs=6.3)

    # ----------------------------------------------------------------- lake side
    card(ax, 116, 54, 30, 18, "Delivery semantics", [
        "key = request_id → order", "deterministic event_id",
        "MERGE on request_id", "one report xor dead-letter"],
        FACE_NOTE, EDGE_NOTE, tfs=7.4, lfs=6.2)

    card(ax, 80, 48, 32, 18, "Lake writer", [
        "Spark Structured Streaming", "Delta MERGE on request_id",
        "publishes DraftStored"], FACE_ORANGE, ORANGE, lfs=6.2)

    arrow(ax, [(90, 78), (90, 66)])
    label(ax, 88.4, 72, "events", fs=5.8, ha="right")
    arrow(ax, [(102, 66), (102, 78)], ls=(0, (3, 2)), lw=1.1)
    label(ax, 103.6, 72, "DraftStored", fs=5.8, ha="left")

    # ------------------------------------------------------------------ storage
    rbox(ax, 2, 24, 196, 20, FACE_SLATE, "#8D9AA6", lw=1.3)
    label(ax, 6, 40.4, "Delta Lake — shared filesystem", fs=9,
          color="#2F3A42", weight="bold")
    tables = ["reports", "events", "study_status", "dead_letters", "dlq"]
    px, pw, gap = 5, 34.4, 3.5
    for i, name in enumerate(tables):
        x = px + i * (pw + gap)
        rbox(ax, x, 27, pw, 9, "white", "#AAB4BD", lw=0.9, rounding=0.8)
        label(ax, x + pw / 2, 31.5, name, fs=6.8, color="#3E4A54",
              ha="center", weight="bold")

    arrow(ax, [(96, 48), (96, 44)])
    label(ax, 97.4, 46, "MERGE", fs=5.6, ha="left")

    # ---------------------------------------------------------------- consumers
    card(ax, 2, 2, 58, 17, "Accounting gate", [
        "every request → exactly one report or dead-letter",
        "no duplicates · no broken causation chains",
        "pass/fail for every benchmark run"],
        "white", SLATE, tfs=8.2, lfs=6.2)

    card(ax, 68, 2, 64, 17, "Review app + reviewers", [
        "NEEDS_REVIEW → approve · edit · reject · requeue",
        "review decisions published to study.events",
        "review_app.py · serve.py"],
        "white", SLATE, tfs=8.2, lfs=6.2)

    card(ax, 138, 2, 60, 17, "Demo site", [
        "static export of a recorded run",
        "pipeline stats · replay player",
        "demo/site/index.html"],
        "white", SLATE, tfs=8.2, lfs=6.2)

    for x in (31, 100, 168):
        arrow(ax, [(x, 24), (x, 19)], ms=8)

    # ---------------------------------------------------------------- title etc.
    fig.suptitle(
        "NeuroStream — as-built streaming architecture",
        fontsize=17, fontweight="bold", y=0.985)
    fig.text(0.5, 0.956,
             "fMRI → text drafts as a service · Kafka event log · Spark Structured Streaming · "
             "MindLLM (fMRI encoder + Vicuna-7B) on GPU · Delta Lake",
             ha="center", fontsize=10.2, color="#444444")

    fig.text(0.5, 0.030,
             "Blue = Kafka topic · Orange = Spark Structured Streaming job · Green = GPU worker · "
             "Slate = storage / consumer · Red = failure path · Dashed = internal follow-up",
             ha="center", fontsize=8.2, color="#444444")
    fig.text(0.5, 0.012,
             "Uploads are historical NSD trials replayed at controlled rates and labeled as replays, "
             "not live scanner input. Every study ends as exactly one report or one dead-letter.",
             ha="center", fontsize=8.0, color="#666666")

    for ext, dpi in (("svg", None), ("pdf", None), ("png", 200)):
        fig.savefig(OUT / f"asbuilt_architecture.{ext}", dpi=dpi,
                    bbox_inches="tight", facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    main()
