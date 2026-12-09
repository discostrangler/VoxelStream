"""Turn a recording from events/record_demo.py into demo/site/data/workflow.json for the Workflow page.

Every message the broker held is kept, in time order, as a compact row
    [t (s since first upload), topic, partition, offset, study, type, producer, attempt]
plus its value (the envelope JSON; for study.state only the state name, which is all the page draws).
Studies carry what the page shows about them: the request, its outcome from the Delta read models, the draft,
the answer key (grading only) and the scan averaged into display blocks.

    python events/export_workflow.py [--rec demo/recorded_events] [--out demo/site/data/workflow.json]
"""
import argparse
import json
import os
import sys
from collections import defaultdict

import numpy as np
import pandas as pd
from deltalake import DeltaTable

R = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, f"{R}/demo")
GRID = (12, 24)
TOPICS = [  # name, role shown on the page, compacted
    ("uploads", "Raw hospital uploads, untrusted wire format", False),
    ("study.events", "The event log: every domain event of every study", False),
    ("draft.jobs", "Commands for GPU workers", False),
    ("draft.retry.5s", "Jobs held back 5 s before attempt 1", False),
    ("draft.retry.30s", "Jobs held back 30 s before attempt 2", False),
    ("study.state", "Latest lifecycle state per study (compacted)", True),
    ("study.dlq", "Everything refused, with the reason", False),
]


def table(rec, name):
    p = f"{rec}/lake/{name}"
    return DeltaTable(p).to_pandas() if os.path.exists(f"{p}/_delta_log") else pd.DataFrame()


def blocks(path, row):
    v = np.load(path, mmap_mode="r")[row].astype(np.float64)
    return [round(float(b.mean()), 2) for b in np.array_split(v, GRID[0] * GRID[1])]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rec", default=f"{R}/demo/recorded_events")
    ap.add_argument("--out", default=f"{R}/demo/site/data/workflow.json")
    args = ap.parse_args()
    rec = args.rec
    faults = json.load(open(f"{rec}/faults.json"))
    offsets = json.load(open(f"{rec}/kafka_offsets.json"))
    acc = json.load(open(f"{rec}/accounting.json"))
    sent = [json.loads(l) for l in open(f"{rec}/replay.jsonl")]
    raw = [json.loads(l) for l in open(f"{rec}/kafka_messages.jsonl")]

    # ---- studies: every request the replay sent, then forged ids, in first-seen order
    sid, studies = {}, []

    def study(rid, **kw):
        if rid not in sid:
            sid[rid] = len(studies)
            studies.append({"id": rid, **kw})
        return sid[rid]
    for s in sent:
        study(s["request_id"], kind=s.get("kind", "ok"))
    for k, rid in faults.get("forged", {}).items():
        study(rid, kind="forged", forged=k)

    # ---- messages
    names = [t[0] for t in TOPICS]
    types, producers = [], []
    tix = lambda x: types.index(x) if x in types else (types.append(x) or len(types) - 1)  # noqa: E731
    pix = lambda x: producers.index(x) if x in producers else (producers.append(x) or len(producers) - 1)  # noqa: E731
    up_ts = [m["ts"] for m in raw if m["topic"] == "uploads"]
    t0 = min(up_ts) if up_ts else min(m["ts"] for m in raw)
    raw.sort(key=lambda m: (m["ts"], names.index(m["topic"]) if m["topic"] in names else 9, m["offset"]))
    rows, vals = [], []
    for m in raw:
        if m["topic"] not in names:
            continue
        v, typ, prod, att = m["value"], None, None, 0
        try:
            j = json.loads(v)
        except ValueError:
            j = None
        t = m["topic"]
        if t == "uploads":
            typ, prod = "Upload", "replay"
            if isinstance(j, dict):
                att = 0
                if j.get("request_id") in sid:
                    s = studies[sid[j["request_id"]]]
                    for k in ("subject", "split", "sample", "task", "chat_idx"):
                        if k in j and k not in s:
                            s[k] = j[k]
        elif t == "study.events":
            if isinstance(j, dict) and "type" in j:
                typ, prod, att = j["type"], j.get("producer", "?"), j.get("attempt", 0) or 0
            else:
                typ, prod = "Unreadable", "intruder"
        elif t == "draft.jobs":
            att = (j or {}).get("attempt", 0) or 0
            typ, prod = "DraftRequested", "retry-relay" if att > 0 else "orchestrator"
        elif t.startswith("draft.retry"):
            att = (j or {}).get("attempt", 0) or 0
            typ, prod = "DraftRequested", "orchestrator"
        elif t == "study.state":
            typ, prod = (j or {}).get("state", "?"), "orchestrator"
            att = (j or {}).get("attempt", 0) or 0
            v = typ
        elif t == "study.dlq":
            if isinstance(j, dict) and "invalid_job" in j:
                typ, prod = "Invalid job", j.get("worker", "worker")
            elif isinstance(j, dict) and "dead" in j:
                typ, prod = "Dead study", "orchestrator"
            elif isinstance(j, dict) and "rejection" in j:
                typ, prod = "Refused event", "orchestrator"
            else:
                typ, prod = "Invalid event", "orchestrator"
        key = m["key"]
        s = sid.get(key, -1)
        if s < 0 and isinstance(j, dict) and j.get("request_id") in sid:
            s = sid[j["request_id"]]
        rows.append([round(m["ts"] - t0, 3), names.index(t), m["partition"], m["offset"], s, tix(typ), pix(prod), att])
        vals.append(v if len(v) < 4000 else v[:4000] + "…")

    # ---- outcomes from the Delta read models
    status, rep, dead = table(rec, "study_status"), table(rec, "reports"), table(rec, "dead_letters")
    rvt = table(rec, "reviews")
    reviews = defaultdict(list)
    for r in (rvt.sort_values("ts").itertuples() if len(rvt) else []):
        reviews[r.request_id].append({"type": r.type, "attempt": int(r.attempt), "t": round(float(r.ts) - t0, 2),
                                      **{k: getattr(r, k) for k in ("reviewer", "reason", "note", "draft") if isinstance(getattr(r, k), str)},
                                      **({"flags": json.loads(r.flags)} if isinstance(r.flags, str) else {})})
    st = status.set_index("request_id") if len(status) else pd.DataFrame()
    rp = rep.set_index("request_id") if len(rep) else pd.DataFrame()
    dl = dead.set_index("request_id") if len(dead) else pd.DataFrame()
    refs = pd.read_parquet(f"{R}/store/references.parquet")
    refmap = {(int(r.subject), r.sample, r.task, int(r.chat_idx)): json.loads(r.answers) for r in refs.itertuples()}
    man = pd.read_parquet(f"{R}/store/manifest.parquet")
    manix = {(int(r.subject), r.sample): r for r in man.itertuples()}
    qa = defaultdict(list)
    for f in ["coco-qa", "a-okvqa"]:
        p = f"{R}/data/cache/{f}.json"
        if os.path.exists(p):
            for e in json.load(open(p)):
                qa[(f, int(e["coco_id"]))].append(e)
    scans = {}
    for s in studies:
        rid = s["id"]
        if len(st) and rid in st.index:
            r = st.loc[rid]
            s["state"], s["attempts"] = r.state, int(r.attempt) + 1
        else:
            s["state"] = None
        if len(rp) and rid in rp.index:
            r = rp.loc[rid]
            s["draft"], s["worker"], s["gpu"] = r.draft, r.worker, r.gpu
            num = lambda x, f: None if pd.isna(x) else f(x)  # noqa: E731
            s["gpu_s"], s["batch"], s["n_deliveries"] = num(r.gpu_seconds, lambda v: round(float(v), 3)), num(r.batch_size, int), num(r.n_deliveries, int)
            if "review" in r.index and isinstance(r.review, str):
                s["review"] = r.review
                if r.review != "auto":
                    s["model_draft"], s["reviewer"] = r.model_draft, r.reviewer
        if rid in reviews:
            s["reviews"] = reviews[rid]
        if len(dl) and rid in dl.index:
            r = dl.loc[rid]
            s["dead_stage"], s["dead_reason"] = r.stage, r.reason
        try:
            key = (int(s["subject"]), s["sample"])
        except (KeyError, TypeError, ValueError):
            continue
        ans = refmap.get((key[0], key[1], s.get("task"), int(s.get("chat_idx", 0))))
        if ans is not None:
            flat = ans if isinstance(ans, list) else [ans]
            s["answers"] = [str(a if isinstance(a, str) else (a[0] if a else "")) for a in flat if a][:3]
        mrow = manix.get(key)
        if mrow is not None:
            s["coco_id"], s["n_voxels"] = int(mrow.coco_id), int(mrow.n_voxels)
            if s.get("task") in ("coco-qa", "a-okvqa"):
                want = [a.strip().lower() for a in s.get("answers", [])]
                cands = [e for e in qa[(s["task"], int(mrow.coco_id))] if str(e["answers"]).strip().lower() in want]
                if cands:
                    q = cands[min(int(s.get("chat_idx", 0)), len(cands) - 1)]["chat"][0]["content"].replace("<fMRI>", "").strip()
                    s["question"] = q.split("\n\nAnswer with option")[0].split("\nAnswer the question")[0].strip()
            k = f"{key[0]}/{key[1]}"
            if k not in scans and os.path.exists(mrow.path):
                scans[k] = blocks(mrow.path, int(mrow.row))

    topics = []
    for name, role, compacted in TOPICS:
        parts = sorted(int(k.split("/")[-1]) for k in offsets["end_offsets"] if k.rsplit("/", 1)[0] == name)
        topics.append({"name": name, "role": role, "compacted": compacted, "partitions": len(parts),
                       "high": [offsets["end_offsets"][f"{name}/{p}"]["high"] for p in parts],
                       "low": [offsets["end_offsets"][f"{name}/{p}"]["low"] for p in parts]})
    gpus = sorted({s["gpu"] for s in studies if s.get("gpu") and s.get("kind") != "forged"})
    meta = {
        "t0": t0, "t_end": rows[-1][0] if rows else 0, "model": faults.get("model"), "gpus": gpus,
        "count": faults.get("count"), "rate": faults.get("rate"), "grid": list(GRID),
        "faults": {"scan_away": faults.get("scan_away"), "scan_subject": 1, "fail_every": 9, "fail_worker": "gpu-b",
                   "forged_at": 45, "forged": faults.get("forged", {})},
        "accounting": {k: acc.get(k) for k in ["sent_unique", "sent_by_kind", "outcomes", "report_rows", "duplicate_report_rows",
                                               "wasted_gpu_generations", "draft_skipped_events", "draft_failed_events",
                                               "retries_scheduled", "completed_after_retry", "benign_repeats",
                                               "transition_rejected", "dlq_rows", "broken_causation_links",
                                               "studies_split_across_partitions", "foreign_report_rows", "parked_drafts",
                                               "review", "latency_s", "PASS"]},
        "review": faults.get("review"),
        "committed": offsets.get("committed", {}),
        "messages": len(rows),
    }
    lp = f"{rec}/learn.json"
    if os.path.exists(lp):
        try:
            meta["learn"] = json.load(open(lp))
        except ValueError:
            pass
    out = {"meta": meta, "topics": topics, "types": types, "producers": producers, "studies": studies,
           "msgs": rows, "vals": vals, "scans": scans}
    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    json.dump(out, open(args.out, "w"), separators=(",", ":"), default=str)
    print(f"{len(rows)} messages, {len(studies)} studies, {len(scans)} scans, {os.path.getsize(args.out) / 1e6:.2f} MB -> {args.out}")
    print("types", types)
    print("producers", producers)


if __name__ == "__main__":
    main()
