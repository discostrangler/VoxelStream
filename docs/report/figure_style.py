"""Shared style and rendered-QA helpers for docs/report/make_figures.py.

Design contract (applies to every figure in the report):

* Drawn at final physical size. Every figure is 183 mm wide (journal double-column
  width) and set in Arial, so a font size in points is the size the reader sees.
  Smallest text is 6 pt.
* One semantic palette across all figures. Blue = Kafka topics / reports stored,
  orange = Spark jobs, green = GPU work, purple = human review, red = terminal,
  grey = storage, consumers and queueing. Figure 1's caption relies on this.
* Multi-panel figures are one comparable row of panels: shared top and bottom edges,
  equal widths and equal gutters, measured on the final rendered layout with a 1.5 pt
  tolerance.
* Every export gets a text audit on the rendered geometry: text against text, text
  against box borders, connectors against text.

Rendered QA is run by ``finish()`` and written to ``figures/qa/<name>.qa.json``.
"""
from __future__ import annotations

import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
from matplotlib.patches import FancyBboxPatch, Rectangle  # noqa: E402

# --- palette ---------------------------------------------------------------------
INK = "#1A1A1A"
MUTED = "#5C5C5C"
GRID = "#D9D9D9"
BLUE, BLUE_FILL = "#0072B2", "#E1EEF7"        # Kafka topic / reports stored
ORANGE, ORANGE_FILL = "#C9791A", "#FBEAD2"    # Spark job
ORANGE_LIGHT = "#EFC58C"                      # Spark stage in the breakdown
GREEN, GREEN_FILL = "#00875A", "#DDF1E8"      # GPU worker / drafts generated
PURPLE, PURPLE_FILL = "#7A5AA6", "#ECE5F4"    # human review
RED, RED_FILL = "#B8322A", "#F8E3E0"          # terminal / refused
GREY, GREY_FILL = "#5C5C5C", "#F1F0EC"        # storage, consumers, queueing
WAIT = "#BFBFBF"                              # time waiting for a GPU
# ordered load levels: light to dark
LOAD_COLORS = ["#7FB3D5", "#2B7BB9", "#0B3D6B"]
OWN, OTHER = BLUE, "#D9841E"                  # own scan / another scan (control)

MM = 1 / 25.4
W_FULL = 183 * MM                             # final width of every figure, inches

TOL_PT = 1.5                                  # panel-alignment tolerance
QA_DIR: Path | None = None                    # set by make_figures.py


def use_style() -> None:
    plt.rcParams.update({
        "font.family": "sans-serif",
        "font.sans-serif": ["Arial", "Helvetica", "DejaVu Sans"],
        "font.size": 7,
        "axes.titlesize": 7.5, "axes.titleweight": "normal", "axes.titlelocation": "left",
        "axes.titlepad": 6.0, "axes.titlecolor": INK,
        "axes.labelsize": 7, "axes.labelcolor": INK, "axes.labelpad": 2.5,
        "xtick.labelsize": 6.5, "ytick.labelsize": 6.5, "xtick.color": INK, "ytick.color": INK,
        "xtick.major.width": 0.5, "ytick.major.width": 0.5,
        "xtick.major.size": 2.5, "ytick.major.size": 2.5,
        "xtick.major.pad": 2.0, "ytick.major.pad": 2.0, "xtick.minor.pad": 2.0, "ytick.minor.pad": 2.0,
        "axes.linewidth": 0.5, "axes.edgecolor": INK,
        "axes.spines.top": False, "axes.spines.right": False,
        "axes.grid": False, "axes.axisbelow": True,
        "lines.linewidth": 1.2, "lines.markersize": 3.6, "lines.markeredgewidth": 0.6,
        "legend.fontsize": 6.5, "legend.frameon": False, "legend.handlelength": 1.5,
        "legend.handletextpad": 0.6, "legend.columnspacing": 1.8, "legend.labelspacing": 0.5,
        "legend.borderaxespad": 0.4, "legend.borderpad": 0.2,
        "text.color": INK,
        "figure.facecolor": "white", "axes.facecolor": "white", "savefig.facecolor": "white",
        "pdf.fonttype": 42, "ps.fonttype": 42, "svg.fonttype": "none",
        "figure.dpi": 110, "savefig.dpi": 300,
        "axes.unicode_minus": True,
    })


# --- layout helpers ---------------------------------------------------------------
def new_row(n: int, height_mm: float, width_ratios=None, wspace: float = 0.05):
    """One row of ``n`` comparable panels at the final physical size."""
    fig, axes = plt.subplots(1, n, figsize=(W_FULL, height_mm * MM), layout="constrained",
                             squeeze=False, gridspec_kw={"width_ratios": width_ratios, "wspace": wspace})
    fig.get_layout_engine().set(w_pad=5 / 72, h_pad=5 / 72)
    for ax in axes[0]:
        ax.tick_params(which="both", bottom=False, left=False)
    return fig, list(axes[0])


def heading(ax, text: str) -> None:
    ax.set_title(text, loc="left", va="baseline")


def value_label(ax, x, y, text, dx=0, dy=4, ha="center", va="bottom", color=INK, size=6.3):
    ax.annotate(text, (x, y), xytext=(dx, dy), textcoords="offset points", ha=ha, va=va,
                fontsize=size, color=color)


def corner_note(fig, text: str) -> None:
    """Context note on the baseline of the shared x label, right aligned."""
    fig.canvas.draw()
    lbl = fig._supxlabel
    if lbl is not None and lbl.get_text():
        bb = lbl.get_window_extent(fig.canvas.get_renderer())
        y_pt = bb.y0 * 72 / fig.dpi + 0.21 * lbl.get_fontsize()       # approx. baseline
    else:
        y_pt = 5 + 0.21 * 6.2
    fig.text(1 - 5 / 72 / fig.get_figwidth(), y_pt / 72 / fig.get_figheight(), text, ha="right",
             va="baseline", fontsize=6.2, color=MUTED)


def place_letters(fig, letters: dict) -> None:
    """Bold panel letters at the top-left of each panel's full bounding box (Nature style)."""
    fig.canvas.draw()
    s = 72 / fig.dpi
    renderer = fig.canvas.get_renderer()
    fw, fh = fig.get_figwidth() * 72, fig.get_figheight() * 72
    for ax, letter in letters.items():
        tight = ax.get_tightbbox(renderer)
        x_pt = min(tight.x0 * s, ax.get_position().x0 * fw - 9.0) - 1.5   # clear of the heading
        y_pt = ax.get_position().y1 * fh + plt.rcParams["axes.titlepad"]
        fig.text(x_pt / fw, y_pt / fh, letter, fontsize=8, fontweight="bold", ha="left", va="baseline",
                color=INK)


def equalize_row(fig, axes, min_gutter_pt: float = 14.0) -> None:
    """Freeze the constrained layout and re-place one row of panels so that every plot area has
    the same width and every gutter is the same (constrained layout alone sizes each gutter by
    its own y-labels). Top and bottom edges are kept."""
    fig.canvas.draw()
    s = 72 / fig.dpi
    renderer = fig.canvas.get_renderer()
    fw = fig.get_figwidth() * 72
    pos = [ax.get_position() for ax in axes]
    decor_l, decor_r = [], []
    for ax, p in zip(axes, pos):
        tb = ax.get_tightbbox(renderer)
        decor_l.append(p.x0 * fw - tb.x0 * s)
        decor_r.append(tb.x1 * s - p.x1 * fw)
    fig.set_layout_engine("none")
    left = max(decor_l) + 8.0                     # room for the bold panel letter
    right = fw - max(max(decor_r), 0.0) - 5.0
    inner = max(decor_l[1:], default=0.0)
    gutter = max(inner + 6.0, min_gutter_pt)
    n = len(axes)
    w = (right - left - (n - 1) * gutter) / n
    for i, (ax, p) in enumerate(zip(axes, pos)):
        x0 = left + i * (w + gutter)
        ax.set_position([x0 / fw, p.y0, w / fw, p.height])
    fig.canvas.draw()


# --- rendered QA ------------------------------------------------------------------
def _rects_pt(fig, axes):
    s = 72 / fig.dpi
    out = []
    for ax in axes:
        p = ax.get_position()
        x0, y0, x1, y1 = p.x0 * fig.get_figwidth() * 72, p.y0 * fig.get_figheight() * 72, \
            p.x1 * fig.get_figwidth() * 72, p.y1 * fig.get_figheight() * 72
        out.append({"x0": round(x0, 3), "x1": round(x1, 3), "y0": round(y0, 3), "y1": round(y1, 3),
                    "w": round(x1 - x0, 3), "h": round(y1 - y0, 3)})
    return out


def audit_alignment(fig, groups) -> dict:
    """``groups`` is a list of (name, axes, width_exempt_reason or None).

    Within a group: shared top and bottom edges, equal heights; equal widths unless a
    reason is recorded; equal gutters between neighbours.
    """
    report, ok = {"tolerance_pt": TOL_PT, "groups": []}, True
    for name, axes, exempt in groups:
        r = _rects_pt(fig, axes)
        g = {"group": name, "panels": r, "width_exemption": exempt, "issues": []}
        tops = [q["y1"] for q in r]
        bottoms = [q["y0"] for q in r]
        if max(tops) - min(tops) > TOL_PT:
            g["issues"].append(f"top edges differ by {max(tops) - min(tops):.2f} pt")
        if max(bottoms) - min(bottoms) > TOL_PT:
            g["issues"].append(f"bottom edges differ by {max(bottoms) - min(bottoms):.2f} pt")
        ws = [q["w"] for q in r]
        if max(ws) - min(ws) > TOL_PT and not exempt:
            g["issues"].append(f"widths differ by {max(ws) - min(ws):.2f} pt without a recorded exemption")
        gut = [r[i + 1]["x0"] - r[i]["x1"] for i in range(len(r) - 1)]
        if gut and max(gut) - min(gut) > TOL_PT:
            g["issues"].append(f"gutters differ by {max(gut) - min(gut):.2f} pt")
        g["status"] = "PASS" if not g["issues"] else "FIX BEFORE DELIVERY"
        ok &= not g["issues"]
        report["groups"].append(g)
    report["status"] = "PASS" if ok else "FIX BEFORE DELIVERY"
    return report


def _iter_texts(fig):
    for t in fig.texts:
        yield t
    for ax in fig.axes:
        for t in (ax.title, ax._left_title, ax._right_title, ax.xaxis.label, ax.yaxis.label):
            yield t
        yield from ax.texts
        if ax.axison:
            yield from ax.get_xticklabels(which="both")
            yield from ax.get_yticklabels(which="both")
        leg = ax.get_legend()
        if leg is not None:
            yield from leg.get_texts()
    for leg in fig.legends:
        yield from leg.get_texts()


def _intersects(a, b, shrink=0.0):
    return (min(a.x1, b.x1) - max(a.x0, b.x0) > shrink) and (min(a.y1, b.y1) - max(a.y0, b.y0) > shrink)


def audit_text(fig) -> dict:
    """Text vs. text, text outside the canvas, text crossing a box border, connectors through text."""
    fig.canvas.draw()
    s = 72 / fig.dpi
    renderer = fig.canvas.get_renderer()
    fw, fh = fig.get_figwidth() * 72, fig.get_figheight() * 72
    issues = []

    def pt(bb):
        return matplotlib.transforms.Bbox.from_extents(bb.x0 * s, bb.y0 * s, bb.x1 * s, bb.y1 * s)

    items = []
    for t in _iter_texts(fig):
        if not t.get_visible() or not t.get_text().strip():
            continue
        bb = pt(t.get_window_extent(renderer))
        if bb.width <= 0 or bb.height <= 0:
            continue
        items.append((t, bb))
    for i, (a, ba) in enumerate(items):
        if ba.x0 < -0.5 or ba.y0 < -0.5 or ba.x1 > fw + 0.5 or ba.y1 > fh + 0.5:
            issues.append({"kind": "outside canvas", "text": a.get_text()[:50]})
        for b, bb in items[i + 1:]:
            if _intersects(ba, bb, shrink=0.6):
                issues.append({"kind": "text overlaps text", "a": a.get_text()[:50], "b": b.get_text()[:50]})

    for ax in fig.axes:
        # text crossing the border of a box it belongs to (or sits on)
        boxes = [p for p in ax.patches if isinstance(p, (Rectangle, FancyBboxPatch))
                 and p.get_visible() and p.get_edgecolor()[3] > 0 and not all(c > 0.95 for c in p.get_edgecolor()[:3])]
        free = [(t, bb) for t, bb in items if t.axes is ax and t in ax.texts and t.get_bbox_patch() is None]
        for p in boxes:
            v = p.get_transform().transform(p.get_path().vertices)
            outer = matplotlib.transforms.Bbox.from_extents(v[:, 0].min() * s, v[:, 1].min() * s,
                                                           v[:, 0].max() * s, v[:, 1].max() * s)
            inner = matplotlib.transforms.Bbox.from_extents(outer.x0 + 1.2, outer.y0 + 1.2,
                                                            outer.x1 - 1.2, outer.y1 - 1.2)
            for t, bb in items:
                inside = (bb.x0 >= inner.x0 and bb.x1 <= inner.x1 and bb.y0 >= inner.y0 and bb.y1 <= inner.y1)
                if _intersects(bb, outer) and not inside:
                    issues.append({"kind": "text crosses a box border", "text": t.get_text()[:50]})
        # connectors through text that is not a labelled overlay
        samples = []
        for ln in ax.lines:
            xy = ln.get_xydata()
            if len(xy) >= 2:
                d = ax.transData.transform(xy)
                samples.extend(zip(d[:-1], d[1:]))
        for p in ax.patches:
            if isinstance(p, matplotlib.patches.FancyArrowPatch):
                # The outline is reported in data coords and ends with a (0, 0) CLOSEPOLY placeholder.
                path = p.get_path()
                real = path.codes != matplotlib.path.Path.CLOSEPOLY
                d = p.get_transform().transform(path.vertices[real])
                samples.extend(zip(d[:-1], d[1:]))
                samples.append((d[-1], d[0]))
        for t, bb in free:                          # every ~0.33 pt along each connector
            for p0, p1 in samples:
                n = int(min(max(np.hypot(*(p1 - p0)) * s / 0.33, 2), 4000))
                for q in np.linspace(p0, p1, n):
                    qx, qy = q[0] * s, q[1] * s
                    if (bb.x0 + 0.8 < qx < bb.x1 - 0.8) and (bb.y0 + 0.8 < qy < bb.y1 - 0.8):
                        issues.append({"kind": "connector crosses text", "text": t.get_text()[:50]})
                        break
                else:
                    continue
                break
    uniq, seen = [], set()
    for i in issues:
        k = json.dumps(i, sort_keys=True)
        if k not in seen:
            seen.add(k)
            uniq.append(i)
    return {"status": "PASS" if not uniq else "FIX BEFORE DELIVERY", "issues": uniq}


def finish(fig, name: str, out_dir: Path, letters: dict | None = None, groups=None, note=None,
           schematic_exemption: str | None = None) -> dict:
    """Label panels, run rendered QA, export PNG (300 dpi) + PDF + SVG, preserve the QA JSON."""
    if note:
        corner_note(fig, note)
    if groups:
        equalize_row(fig, groups[0][1])
    if letters:
        place_letters(fig, letters)
    fig.canvas.draw()
    if groups:
        align = audit_alignment(fig, groups)
    else:
        align = {"status": "EXEMPT", "reason": schematic_exemption or "single free-positioned canvas",
                 "tolerance_pt": TOL_PT}
    text = audit_text(fig)
    sizes = [t.get_fontsize() for t in _iter_texts(fig) if t.get_visible() and t.get_text().strip()]
    smallest = round(min(sizes), 2) if sizes else None
    for ext in ("png", "pdf", "svg"):
        fig.savefig(out_dir / f"{name}.{ext}")
    qa = {"figure": name, "size_mm": [round(fig.get_figwidth() * 25.4, 1), round(fig.get_figheight() * 25.4, 1)],
          "smallest_font_pt": smallest, "font_floor_pt": 5.0,
          "alignment": align, "text_audit": text}
    if smallest is not None and smallest < 5.0:
        qa["font_audit"] = "FIX BEFORE DELIVERY"
    else:
        qa["font_audit"] = "PASS"
    if QA_DIR is not None:
        QA_DIR.mkdir(parents=True, exist_ok=True)
        (QA_DIR / f"{name}.qa.json").write_text(json.dumps(qa, indent=1))
    plt.close(fig)
    flag = "ok " if text["status"] == "PASS" and align["status"] != "FIX BEFORE DELIVERY" and qa["font_audit"] == "PASS" else "FIX"
    n = len(text["issues"])
    print(f"[{flag}] {name:<28} alignment={align['status']:<20} text issues={n}  smallest font={smallest} pt")
    for i in text["issues"][:12]:
        print("        ", i)
    for g in align.get("groups", []):
        for i in g["issues"]:
            print("         alignment:", g["group"], i)
    return qa
