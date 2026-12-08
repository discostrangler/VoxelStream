"""Simulated hospital uploads: replay catalog items into the Kafka `requests` topic.

Each request gets a fresh request_id (attempt 0) and the enqueue time `ts`.
Traffic shapes:
    --rate R --count N        steady R requests/second
    --burst N                 N requests as fast as possible
Fault injection (fractions of the emitted requests, for the failure experiments):
    --bad-format F            unparseable JSON or missing fields  -> Spark sends to dead-letter
    --missing-scan F          a sample id that does not exist     -> Spark sends to dead-letter
    --duplicate F             the same request (same request_id) sent twice -> one row in results
A run log (one JSON line per emitted request) is written with --log for later accounting.

    python pipeline/replay.py --subjects 1 --tasks coco-caption --rate 5 --count 100
"""
import argparse
import json
import os
import random
import sys
import time
import uuid

import pandas as pd
from confluent_kafka import Producer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import ITEMS, MODEL_VERSION, PRODUCER_CONF, TASKS, TOPIC_REQUESTS, bootstrap  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--subjects", type=int, nargs="+", default=list(range(1, 9)))
    ap.add_argument("--tasks", nargs="+", default=TASKS)
    ap.add_argument("--count", type=int, default=100)
    ap.add_argument("--rate", type=float, default=None, help="requests per second (default: burst)")
    ap.add_argument("--burst", type=int, default=None, help="send this many at once (overrides --count)")
    ap.add_argument("--bad-format", type=float, default=0.0)
    ap.add_argument("--missing-scan", type=float, default=0.0)
    ap.add_argument("--duplicate", type=float, default=0.0)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--run-id", default=None, help="tag stored on every request (default: random)")
    ap.add_argument("--log", default=None, help="write one JSON line per emitted request here")
    ap.add_argument("--topic", default=TOPIC_REQUESTS, help="target topic (event pipeline: uploads)")
    ap.add_argument("--items", default=None, help="parquet of exact items to send, in order (pipeline-vs-standalone check)")
    args = ap.parse_args()

    n = args.burst if args.burst is not None else args.count
    rng = random.Random(args.seed)
    items = pd.read_parquet(ITEMS)
    items = items[items.subject.isin(args.subjects) & items.task.isin(args.tasks)]
    if len(items) == 0:
        sys.exit("no catalog items match --subjects/--tasks")
    if args.items:
        picks = pd.read_parquet(args.items)[["subject", "split", "sample", "task", "chat_idx"]].to_dict("records")
        n = len(picks)
    else:
        picks = items.sample(n=n, replace=n > len(items), random_state=args.seed).to_dict("records")
    run_id = args.run_id or uuid.uuid4().hex[:8]

    p = Producer({**PRODUCER_CONF, "bootstrap.servers": bootstrap(), "enable.idempotence": True, "acks": "all",
                  "linger.ms": 5})
    log = open(args.log, "a") if args.log else None
    kinds = {"ok": 0, "bad_format": 0, "missing_scan": 0, "duplicate": 0}
    t0 = time.time()
    for i, it in enumerate(picks):
        if args.rate:  # pace against the wall clock so slow sends don't drift
            delay = t0 + i / args.rate - time.time()
            if delay > 0:
                time.sleep(delay)
        rid = str(uuid.uuid4())
        req = {"request_id": rid, "attempt": 0, "subject": int(it["subject"]), "split": it["split"],
               "sample": it["sample"], "task": it["task"], "chat_idx": int(it["chat_idx"]),
               "model_version": MODEL_VERSION, "ts": time.time(), "run_id": run_id}
        u = rng.random()
        if u < args.bad_format:
            kind = "bad_format"
            value = rng.choice([json.dumps({k: v for k, v in req.items() if k != "sample"}),
                                "{not json", json.dumps(dict(req, subject="one"))])
        elif u < args.bad_format + args.missing_scan:
            kind = "missing_scan"
            value = json.dumps(dict(req, sample="sample999999999"))
        else:
            kind = "ok"
            value = json.dumps(req)
        p.produce(args.topic, key=rid, value=value)
        kinds[kind] += 1
        if log:
            log.write(json.dumps({"request_id": rid, "kind": kind, "run_id": run_id, "ts": req["ts"]}) + "\n")
        if kind == "ok" and rng.random() < args.duplicate:
            p.produce(args.topic, key=rid, value=value)
            kinds["duplicate"] += 1
        p.poll(0)
    left = p.flush(60)
    dt = time.time() - t0
    if log:
        log.close()
    print(json.dumps({"run_id": run_id, "sent": n, "seconds": round(dt, 2),
                      "rate": round(n / dt, 1) if dt else None, "unflushed": left, **kinds}))
    if left:
        sys.exit(1)


if __name__ == "__main__":
    main()
