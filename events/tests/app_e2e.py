"""End-to-end test of the review app against a running stack (events/serve.py --dry-run ...).

    python events/tests/app_e2e.py --url http://NODE:8050 --token TOKEN [--out result.json]

Through the app's HTTP API only, except one forged Kafka message:
    upload .npy (short-answer question)  -> NEEDS_REVIEW [uploaded_scan] -> edit    -> COMPLETED, report = edited text
    upload .csv (caption)                -> NEEDS_REVIEW                  -> approve -> COMPLETED, report = model draft
    upload .npy (multiple choice)        -> reject -> DEAD (review) -> requeue -> NEEDS_REVIEW (attempt 1) -> approve
    catalog trial                        -> COMPLETED without review (no flag)
    8 uploads at once                    -> all 8 NEEDS_REVIEW, one study each
    refused before Kafka: wrong voxel count, NaN, constant scan, QA without question, text that is not numbers,
                          unknown subject, no token (401), no X-NS header (403), decision without a name
    forged upload message naming a scan that was never uploaded -> DEAD scan_not_found (validator UDF)
    decision on a COMPLETED study        -> refused by the app
"""
import argparse
import io
import json
import os
import sys
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor

import numpy as np

R = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path[:0] = [f"{R}/events", f"{R}/pipeline"]


class Client:
    def __init__(self, url, token):
        self.url, self.cookie = url.rstrip("/"), f"ns_token={token}"

    @staticmethod
    def nan(c):
        raise ValueError(f"{c} in a JSON response: browsers refuse it")

    def call(self, path, body=None, ctype="application/json", auth=True, xns=True):
        h = {"Cookie": self.cookie} if auth else {}
        if xns:
            h["X-NS"] = "1"
        data = None
        if body is not None:
            data = body if isinstance(body, bytes) else json.dumps(body).encode()
            h["Content-Type"] = ctype
        req = urllib.request.Request(self.url + path, data=data, headers=h, method="POST" if body is not None else "GET")
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                raw = r.read()
                return r.status, (json.loads(raw, parse_constant=Client.nan) if r.headers.get("Content-Type", "").startswith("application/json") else raw)
        except urllib.error.HTTPError as e:
            raw = e.read()
            try:
                return e.code, json.loads(raw)
            except ValueError:
                return e.code, raw.decode(errors="replace")

    def upload(self, subject, task, data, filename, question=None, choices=None, who="e2e"):
        from urllib.parse import urlencode
        q = urlencode({"subject": subject, "task": task, "filename": filename, "who": who, "question": question or "",
                       "choices": json.dumps(choices or [])})
        return self.call(f"/api/upload?{q}", data, "application/octet-stream")

    def wait(self, rid, states, timeout=180, attempt=None):
        t = time.time()
        while time.time() - t < timeout:
            code, s = self.call(f"/api/study/{rid}")
            if code == 200 and s.get("status") and s["status"]["state"] in states and (attempt is None or s["status"]["attempt"] == attempt):
                if (s["status"]["state"] != "COMPLETED" or s.get("report")) and (s["status"]["state"] != "DEAD" or s.get("dead")):
                    # the report / dead-letter row lands a moment after the state does
                    return s
            time.sleep(1.5)
        raise TimeoutError(f"{rid}: not in {states} after {timeout}s (last: {s if code == 200 else code})")


def npy(v):
    b = io.BytesIO()
    np.save(b, v)
    return b.getvalue()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", required=True)
    ap.add_argument("--token", required=True)
    ap.add_argument("--out")
    args = ap.parse_args()
    c = Client(args.url, args.token)
    res, ok = {}, {}

    code, ov = c.call("/api/overview")
    assert code == 200, ov
    nvox = {int(k): v for k, v in ov["subjects"].items()}
    cat1 = c.call("/api/catalog?subject=1&task=coco-qa")[1][0]
    code, raw = c.call(f"/api/scan.npy?subject=1&sample={cat1['sample']}")
    v1 = np.load(io.BytesIO(raw))
    ok["download_scan"] = code == 200 and v1.shape == (nvox[1],)

    # ---- refused before anything is stored or sent
    bad = {
        "wrong_voxel_count": c.upload(1, "coco-caption", npy(v1[:-5]), "short.npy"),
        "nan": c.upload(1, "coco-caption", npy(np.where(np.arange(v1.size) == 7, np.nan, v1).astype(np.float32)), "nan.npy"),
        "constant": c.upload(1, "coco-caption", npy(np.ones(nvox[1], np.float32)), "flat.npy"),
        "qa_without_question": c.upload(1, "coco-qa", npy(v1), "q.npy"),
        "mc_one_choice": c.upload(1, "a-okvqa", npy(v1), "mc.npy", "What?", ["only"]),
        "not_numbers": c.upload(1, "coco-caption", b"voxel,value\n1,2\n", "h.csv"),
        "unknown_subject": c.upload(9, "coco-caption", npy(v1), "s9.npy"),
    }
    res["refused"] = {k: [code, body.get("error") if isinstance(body, dict) else body] for k, (code, body) in bad.items()}
    ok["refused_all_400"] = all(code == 400 for code, _ in bad.values())
    ok["no_token_401"] = c.call("/api/overview", auth=False)[0] == 401
    ok["no_xns_403"] = c.call("/api/submit", {"subject": 1}, xns=False)[0] == 403

    # ---- 1. .npy short-answer question -> edit
    code, u1 = c.upload(1, "coco-qa", npy(v1), "scan1.npy", "What is on the table?")
    assert code == 200, u1
    s = c.wait(u1["request_id"], {"NEEDS_REVIEW"})
    ok["upload_needs_review"] = s["status"]["review_flags"] == ["uploaded_scan"] and s["pending"] is not None
    ok["upload_question_shown"] = s["question"] == "What is on the table?" and s["answers"] is None
    model1 = s["pending"]["draft"]
    ok["no_name_refused"] = c.call(f"/api/review/{u1['request_id']}", {"action": "approve", "reviewer": ""})[0] == 400
    code, d = c.call(f"/api/review/{u1['request_id']}", {"action": "edit", "reviewer": "dr-e2e", "draft": "A pizza.", "note": "e2e"})
    assert code == 200, d
    s = c.wait(u1["request_id"], {"COMPLETED"})
    ok["edit_stored"] = s["report"]["draft"] == "A pizza." and s["report"]["review"] == "edited" and s["report"]["reviewer"] == "dr-e2e" \
        and s["report"]["model_draft"] == model1
    ok["decision_on_completed_refused"] = c.call(f"/api/review/{u1['request_id']}", {"action": "approve", "reviewer": "x"})[0] == 400

    # ---- 2. .csv caption, subject 2 -> approve
    cat2 = c.call("/api/catalog?subject=2&task=coco-caption")[1][0]
    v2 = np.load(io.BytesIO(c.call(f"/api/scan.npy?subject=2&sample={cat2['sample']}")[1]))
    code, u2 = c.upload(2, "coco-caption", ",".join(f"{x:.6g}" for x in v2).encode(), "scan2.csv")
    assert code == 200, u2
    s = c.wait(u2["request_id"], {"NEEDS_REVIEW"})
    model = s["pending"]["draft"]
    c.call(f"/api/review/{u2['request_id']}", {"action": "approve", "reviewer": "dr-e2e"})
    s = c.wait(u2["request_id"], {"COMPLETED"})
    ok["approve_stored"] = s["report"]["draft"] == model and s["report"]["review"] == "approved"
    ok["csv_scan_matches"] = s["scan"]["n_voxels"] == nvox[2]

    # ---- 3. multiple choice -> reject -> requeue -> approve
    code, u3 = c.upload(1, "a-okvqa", npy(v1), "scan3.npy", "What animal is shown?", ["cat", "dog", "horse"])
    assert code == 200, u3
    c.wait(u3["request_id"], {"NEEDS_REVIEW"})
    c.call(f"/api/review/{u3['request_id']}", {"action": "reject", "reviewer": "dr-e2e", "reason": "poor_quality"})
    s = c.wait(u3["request_id"], {"DEAD"})
    ok["reject_dead"] = s["dead"] is not None and s["dead"]["stage"] == "review" and s["dead"]["reason"] == "poor_quality"
    c.call(f"/api/review/{u3['request_id']}", {"action": "requeue", "reviewer": "dr-e2e", "note": "try again"})
    s = c.wait(u3["request_id"], {"NEEDS_REVIEW"}, attempt=1)
    c.call(f"/api/review/{u3['request_id']}", {"action": "approve", "reviewer": "dr-e2e"})
    s = c.wait(u3["request_id"], {"COMPLETED"})
    ok["requeue_then_approved"] = s["report"]["attempt"] == 1 and s["report"]["review"] == "approved" and s["status"]["n_requeues"] == 1
    ok["mc_prompt_has_choices"] = s["choices"] == ["cat", "dog", "horse"]

    # ---- 4. catalog trial: no review flag
    code, u4 = c.call("/api/submit", {**cat1, "who": "e2e"})
    s = c.wait(u4["request_id"], {"COMPLETED"})
    ok["catalog_auto"] = s["report"]["review"] == "auto" and s["answers"] is not None

    # ---- 5. 8 uploads at once
    def one(i):
        sub = 1 + i % 2
        v = v1 if sub == 1 else v2
        return c.upload(sub, "coco-caption", npy((v + 0.01 * i).astype(np.float32)), f"burst{i}.npy")[1]["request_id"]
    with ThreadPoolExecutor(8) as ex:
        rids = list(ex.map(one, range(8)))
    burst = [c.wait(r, {"NEEDS_REVIEW"}) for r in rids]
    ok["burst_all_need_review"] = len(set(rids)) == 8 and all(b["status"]["review_flags"] == ["uploaded_scan"] for b in burst)

    # ---- 6. forged upload naming a scan nobody uploaded
    from confluent_kafka import Producer
    from common import PRODUCER_CONF, bootstrap
    rid = str(uuid.uuid4())
    p = Producer({**PRODUCER_CONF, "bootstrap.servers": bootstrap()})
    p.produce("uploads", key=rid, value=json.dumps({"request_id": rid, "attempt": 0, "subject": 1, "split": "upload",
              "sample": "up000000000000", "task": "coco-caption", "chat_idx": 0, "model_version": "mindllm-base", "ts": time.time()}))
    p.flush(30)
    s = c.wait(rid, {"DEAD"})
    ok["forged_upload_dead"] = s["dead"]["reason"] == "scan_not_found" and s["dead"]["stage"] in ("validate", "validation")
    res["forged_dead"] = s["dead"]

    code, ov = c.call("/api/overview")
    res["counts"] = ov["counts"]
    res["checks"] = ok
    res["PASS"] = all(ok.values())
    print(json.dumps(res, indent=1, default=str))
    if args.out:
        json.dump(res, open(args.out, "w"), indent=1, default=str)
    sys.exit(0 if res["PASS"] else 1)


if __name__ == "__main__":
    main()
