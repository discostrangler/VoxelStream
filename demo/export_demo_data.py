"""Export real data for the presentation demo.

Inputs (all real):
  demo/recorded_run/          a recorded pipeline run (replay log + its Delta tables)
  store/                      packaged NSD scans, manifest, catalog items, references
  data/cache/{coco-qa,a-okvqa}.json   question text for the QA tasks
Outputs:
  demo/site/data/demo.json    run timeline, upload picks, totals
  demo/site/data/scans.json   each scan used, averaged into 12x24 blocks for display

    python demo/export_demo_data.py
"""
import json
import os
import random
import sys
import time
from collections import defaultdict

import numpy as np
import pandas as pd
from deltalake import DeltaTable

R = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RUN = os.environ.get("RUN", f"{R}/demo/recorded_run")
OUT = os.environ.get("OUT", f"{R}/demo/site/data")
GRID = (12, 24)  # rows x cols of display blocks
os.makedirs(OUT, exist_ok=True)


def delta(name, run_dir=True):
    return DeltaTable(f"{RUN}/lake/{name}").to_pandas()


def strip(path, row):
    v = np.load(path, mmap_mode="r")[row].astype(np.float64)
    n = GRID[0] * GRID[1]
    blocks = [b.mean() for b in np.array_split(v, n)]  # contiguous voxels, storage order
    return [round(float(x), 2) for x in blocks]


def clean(x):
    if x is None or (isinstance(x, float) and np.isnan(x)):
        return None
    if isinstance(x, (np.integer,)):
        return int(x)
    if isinstance(x, (np.floating,)):
        return round(float(x), 3)
    return x


def main():
    manifest = pd.read_parquet(f"{R}/store/manifest.parquet")
    items = pd.read_parquet(f"{R}/store/items.parquet")
    refs = pd.read_parquet(f"{R}/store/references.parquet")
    man = {(int(r.subject), r.sample): r for r in manifest.itertuples()}
    refmap = {(int(r.subject), r.sample, r.task, int(r.chat_idx)): json.loads(r.answers) for r in refs.itertuples()}

    # question text for QA tasks, matched on coco_id and the reference answer
    qa = defaultdict(list)
    for f in ["coco-qa", "a-okvqa"]:
        for e in json.load(open(f"{R}/data/cache/{f}.json")):
            qa[(f, int(e["coco_id"]))].append(e)

    def question(task, coco_id, answers, chat_idx):
        if task not in ("coco-qa", "a-okvqa"):
            return None
        want = [str(a).strip().lower() for a in (answers if isinstance(answers, list) else [answers])]
        cands = [e for e in qa[(task, coco_id)] if str(e["answers"]).strip().lower() in want]
        if not cands:
            return None
        text = cands[min(chat_idx, len(cands) - 1)]["chat"][0]["content"].replace("<fMRI>", "").strip()
        if task == "a-okvqa":
            text = text.split("\n\nAnswer with option")[0]
        else:
            text = text.split("\nAnswer the question")[0]
        return text.strip()

    def describe(subject, sample, task, chat_idx):
        m = man[(subject, sample)]
        ans = refmap.get((subject, sample, task, chat_idx))
        flat = ans if isinstance(ans, list) else [ans]
        flat = [a if isinstance(a, str) else (a[0] if a else "") for a in flat]
        return {"subject": subject, "sample": sample, "task": task, "chat_idx": chat_idx,
                "coco_id": int(m.coco_id), "n_voxels": int(m.n_voxels), "bytes": int(m.n_voxels) * 4,
                "sha256": m.sha256, "question": question(task, int(m.coco_id), flat, chat_idx),
                "answers": [str(a) for a in flat if a][:3]}

    # --- recorded run timeline ---
    sent = pd.read_json(f"{RUN}/replay.jsonl", lines=True)
    req = delta("requests")
    hist = delta("results_history")
    rep = delta("reports")
    dead = delta("dead_letters")
    t0 = float(sent.ts.min())
    first_delivery = hist.sort_values("kafka_ts").drop_duplicates("request_id")
    retried = set(hist[hist.attempt > 0].request_id)
    timeline, scans_needed = [], {}
    rq = req.drop_duplicates("request_id").set_index("request_id")
    fd = first_delivery.set_index("request_id")
    dd = dead.drop_duplicates("request_id").set_index("request_id")
    for s in sent.sort_values("ts").itertuples():
        rid = s.request_id
        e = {"id": rid[:8], "kind": s.kind, "phase": s.run_id, "t_upload": round(s.ts - t0, 3)}
        if rid in rq.index:
            r = rq.loc[rid]
            e["t_valid"] = round(float(r.validated_ts) - t0, 3) if pd.notna(r.validated_ts) else None
            if pd.notna(r.subject) and pd.notna(r.task):
                e.update(subject=int(r["subject"]), sample=r["sample"], task=r["task"],
                         chat_idx=clean(r["chat_idx"]))
        if rid in fd.index:
            h = fd.loc[rid]
            e.update(outcome="report", worker=h.worker, partition=int(h.kafka_partition),
                     offset=int(h.kafka_offset), attempt=int(h.attempt),
                     t_fetch=round(float(h.fetched_ts) - t0, 3),
                     t_gen_start=round(float(h.gen_start_ts) - t0, 3),
                     t_gen_end=round(float(h.gen_end_ts) - t0, 3),
                     t_published=round(h.kafka_ts.timestamp() - t0, 3), retried=rid in retried,
                     draft=h.draft, gpu=h.gpu)
            key = (e["subject"], e["sample"])
            scans_needed[key] = True
            d = describe(e["subject"], e["sample"], e["task"], int(e["chat_idx"]))
            e["question"], e["answers"], e["coco_id"] = d["question"], d["answers"], d["coco_id"]
        elif rid in dd.index:
            d = dd.loc[rid]
            e.update(outcome="dead", stage=d.stage, reason=d.reason,
                     t_dead=round(float(d.failed_ts) - t0, 3))
        else:
            e["outcome"] = "unaccounted"
        timeline.append({k: clean(v) for k, v in e.items()})

    # --- upload picks: real scans across all eight subjects and four tasks ---
    rng = random.Random(4)
    picks = []
    for subj in range(1, 9):
        for task in ["coco-caption", "coco-caption-previous", "coco-qa", "a-okvqa"]:
            pool = items[(items.subject == subj) & (items.task == task)]
            if len(pool) == 0:
                continue
            it = pool.iloc[rng.randrange(len(pool))]
            d = describe(subj, it["sample"], task, int(it["chat_idx"]))
            if task in ("coco-qa", "a-okvqa") and not d["question"]:
                continue
            picks.append(d)
            scans_needed[(subj, it["sample"])] = True

    scans = {}
    for (subj, sample) in scans_needed:
        m = man[(subj, sample)]
        scans[f"{subj}/{sample}"] = strip(m.path, int(m.row))

    acc = json.load(open(f"{RUN}/accounting.json"))
    replay = [json.loads(l) for l in open(f"{RUN}/replay_summary.jsonl")]
    vox = manifest.groupby("subject").n_voxels.first().to_dict()
    ok = [e for e in timeline if e.get("outcome") == "report"]
    med = lambda xs: round(float(np.median(xs)), 3)  # noqa: E731
    meta = {
        "recorded": time.strftime("%Y-%m-%d", time.localtime(t0)),
        "generator_mode": ("CPU dry-run placeholder drafts" if "dry-run" in set(hist.gpu)
                           else f"MindLLM (Vicuna-7B) on {', '.join(sorted(set(hist.gpu)))}"),
        "workers": sorted(set(e["worker"] for e in ok)),
        "failure_injection": "gpu-b fails every 9th batch; the request is re-queued with attempt + 1",
        "replay": replay, "accounting": {k: acc.get(k) for k in
                                          ["sent_unique", "outcomes", "report_rows", "duplicate_report_rows",
                                           "latency_s", "upload_to_validated_s", "PASS"]},
        "catalog": {"scans": int(len(manifest)), "items": int(len(items)),
                    "items_by_task": items.groupby("task").size().to_dict(),
                    "voxels_by_subject": {str(k): int(v) for k, v in vox.items()}},
        "grid": list(GRID),
        "stage_medians_s": {
            "upload_to_validated": med([e["t_valid"] - e["t_upload"] for e in ok]),
            "validated_to_gpu": med([e["t_gen_start"] - e["t_valid"] for e in ok]),
            "generate": med([e["t_gen_end"] - e["t_gen_start"] for e in ok]),
            "draft_to_published": med([e["t_published"] - e["t_gen_end"] for e in ok]),
        },
    }
    json.dump({"meta": meta, "timeline": timeline, "picks": picks},
              open(f"{OUT}/demo.json", "w"), separators=(",", ":"))
    json.dump(scans, open(f"{OUT}/scans.json", "w"), separators=(",", ":"))
    print(json.dumps(meta["stage_medians_s"]), len(timeline), "events,", len(picks), "picks,", len(scans), "scans")
    print("outcomes:", pd.Series([e["outcome"] for e in timeline]).value_counts().to_dict())
    print("qa questions found:", sum(1 for e in ok if e.get("question")), "/",
          sum(1 for e in ok if e.get("task") in ("coco-qa", "a-okvqa")))
    print("sizes:", {f: os.path.getsize(f"{OUT}/{f}") for f in os.listdir(OUT)})


if __name__ == "__main__":
    main()
