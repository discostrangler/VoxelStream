"""Build the artifact version of the review app: the same page (events/review_app.html) with the pipeline simulated
in the browser (events/review_app_mock.js), on data from a real-model recording (events/record_demo.py --review).

    demo/app_site/index.html   review_app.html + the mock script tag + a search description
    demo/app_site/mock.js      copy of events/review_app_mock.js
    demo/app_site/data.json    the recording's studies: request, question/choices, answer key, the events from the
                               Delta events table, report / dead letter / reviews, the scan as 12x24 blocks; the
                               full voxel vector (float32, base64) for one trial per subject and draft type so "Use as upload" works

    python events/build_app_demo.py [--rec demo/recorded_events_review] [--out demo/app_site]
"""
import argparse
import base64
import hashlib
import json
import os
import shutil
import sys

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
R = os.path.dirname(HERE)
sys.path[:0] = [HERE, f"{R}/pipeline"]
from deltalake import DeltaTable  # noqa: E402
import review_app as A  # noqa: E402
import uploads as U  # noqa: E402

REWIND = 12        # flagged drafts put back in the queue for the visitor to decide
SCAN_TRIALS_PER = 0   # trials per (subject, draft type) whose full scan ships (0: none; NSD scans are not redistributed)
SEARCH = ("A review desk for a brain-decoding pipeline: upload an fMRI scan or pick a recorded trial, watch it move "
          "through validation and GPU generation, then approve, correct, reject or re-run the model's draft and open "
          "the signed report. A demo that simulates the pipeline in the browser on a recorded MindLLM run.")


def table(rec, name):
    p = f"{rec}/lake/{name}"
    return DeltaTable(p).to_pandas() if os.path.exists(f"{p}/_delta_log") else pd.DataFrame()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rec", default=f"{R}/demo/recorded_events_review")
    ap.add_argument("--out", default=f"{R}/demo/app_site")
    args = ap.parse_args()
    rec = args.rec
    cat = A.Catalog()
    ev, rep, dead, rv = (table(rec, n) for n in ("events", "reports", "dead_letters", "reviews"))
    ev = ev.sort_values(["ts", "offset"])
    by_ev = {k: g for k, g in ev.groupby("request_id")}
    rep = rep.set_index("request_id")
    dead = dead.set_index("request_id")
    rvs = {k: g.sort_values("ts") for k, g in rv.groupby("request_id")}
    studies, scans, blocks_done = [], {}, set()
    for rid, g in by_ev.items():
        events = []
        req = None
        for r in g.itertuples():
            try:
                p = json.loads(r.payload)
            except (TypeError, ValueError):
                p = r.payload
            if r.type == "StudyUploaded":
                req = p
            events.append({"type": r.type, "ts": round(float(r.ts), 3), "attempt": int(r.attempt), "producer": r.producer, "payload": p})
        if not req:
            continue
        s = {"id": rid, "request": {k: req.get(k) for k in ("subject", "split", "sample", "task", "chat_idx", "priority", "run_id")},
             "events": events}
        subj, split, sample, task, ci = int(req["subject"]), req["split"], req["sample"], req["task"], int(req.get("chat_idx") or 0)
        s["question"], s["choices"] = cat.question(subj, split, sample, task, ci)
        s["answers"] = cat.answers(subj, split, sample, task, ci)
        if rid in rep.index:
            r = rep.loc[rid]
            s["report"] = A.finite(A.clean(r.drop(labels=["n_deliveries"], errors="ignore")))
        if rid in dead.index:
            s["dead"] = A.finite(A.clean(dead.loc[rid]))
        if rid in rvs:
            s["reviews"] = [A.finite({**A.clean(x), "flags": A.flags_of(x["flags"])}) for _, x in rvs[rid].iterrows()]
        key = f"{subj}/{sample}"
        if key not in blocks_done:
            b = cat.blocks(subj, split, sample)
            if "values" in b:
                scans[key] = {"values": b["values"], "n_voxels": b["n_voxels"]}
            blocks_done.add(key)
        studies.append(A.finite(json.loads(json.dumps(s, default=A.jdefault))))

    # flagged drafts with real text go back to the queue (the earliest ones, so every flag type appears if it can)
    rewind = []
    for s in sorted(studies, key=lambda s: s["events"][0]["ts"]):
        rq = [x for x in s.get("reviews", []) if x["type"] == "ReviewRequested"]
        if rq and rq[0].get("draft") and s.get("report") and len(rewind) < REWIND:
            rewind.append(s["id"])

    # full scans for a few completed catalog trials, two per subject, so the upload path can be tried with real data
    full = {}
    done = [s for s in studies if s.get("report") and s["request"]["split"] == "test"]
    for subj in range(1, 9):
        for task in A.TASK_NAMES:
            pick = [x for x in done if x["request"]["subject"] == subj and x["request"]["task"] == task][:SCAN_TRIALS_PER]
            for s in pick:
                v = cat.store().get(subj, "test", s["request"]["sample"]).astype(np.float32)
                full[f"{subj}/{s['request']['sample']}"] = {"b64": base64.b64encode(v.tobytes()).decode(),
                                                            "sha256": hashlib.sha256(v.tobytes()).hexdigest()}
    meta = json.load(open(f"{rec}/faults.json"))
    data = {"studies": studies, "scans": scans, "full_scans": full, "rewind": rewind,
            "subjects": {s: U.n_voxels(s) for s in range(1, 9)}, "tasks": A.TASK_NAMES,
            "policy": {"sample_pct": 15.0, "flag_after_retry": False, "auto_approve": [], "review_uploads": True},
            "recording": {"model": meta.get("model"), "gpu": sorted({s["report"]["gpu"] for s in studies if s.get("report")}),
                          "n": len(studies)}}
    os.makedirs(args.out, exist_ok=True)
    json.dump(data, open(f"{args.out}/data.json", "w"), separators=(",", ":"), allow_nan=False)
    html = open(f"{HERE}/review_app.html").read()
    html = html.replace("<title>NeuroStream review</title>",
                        f'<title>NeuroStream review</title>\n<meta name="claude:search" content="{SEARCH}">', 1)
    html = html.replace('<script>\n"use strict";', '<script src="mock.js"></script>\n<script>\n"use strict";', 1)
    assert 'src="mock.js"' in html and "claude:search" in html
    open(f"{args.out}/index.html", "w").write(html)
    shutil.copy(f"{HERE}/review_app_mock.js", f"{args.out}/mock.js")
    # the same data and mock for the site's Review desk page (demo/site/pages/desk.js)
    shutil.copy(f"{args.out}/data.json", f"{R}/demo/site/data/desk.json")
    shutil.copy(f"{HERE}/review_app_mock.js", f"{R}/demo/site/lib/desk-mock.js")
    print(json.dumps({"studies": len(studies), "scans": len(scans), "full_scans": len(full), "rewind": len(rewind),
                      "data_mb": round(os.path.getsize(f"{args.out}/data.json") / 1e6, 2)}))


if __name__ == "__main__":
    main()
