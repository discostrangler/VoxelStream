"""Operations dashboard: volume, wait times, failures and GPU cost, from the Delta tables + Kafka.

Writes one self-contained HTML page (no external scripts). Open it in a browser, e.g. from
JupyterLab: right-click the file -> "Open in New Browser Tab".

    python pipeline/dashboard.py                       # one snapshot -> dashboard/index.html
    python pipeline/dashboard.py --watch 10            # rewrite every 10 s (page reloads itself)
    python pipeline/dashboard.py --run-id 152570bb     # only one replay run
    python pipeline/dashboard.py --lake /path/to/lake  # a different lake (e.g. a saved run)
"""
import argparse
import glob
import html
import json
import math
import os
import sys
import time

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import LAKE, ROOT, TOPIC_REQUESTS, TOPIC_VALIDATED, bootstrap  # noqa: E402

BIN_CHOICES = [5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600]


def read_delta(lake, name, columns=None):
    path = f"{lake}/{name}"
    if not os.path.exists(f"{path}/_delta_log"):
        return pd.DataFrame(columns=columns or [])
    from deltalake import DeltaTable
    return DeltaTable(path).to_pandas(columns=columns)


def kafka_backlog(lake):
    """Requests waiting for Spark validation, and validated requests waiting for a GPU worker."""
    try:
        from confluent_kafka import Consumer, TopicPartition
        c = Consumer({"bootstrap.servers": bootstrap(), "group.id": "generators",
                      "socket.timeout.ms": 3000, "session.timeout.ms": 6000})
        out = {}
        md = c.list_topics(timeout=3)
        missing = [t for t in (TOPIC_REQUESTS, TOPIC_VALIDATED) if t not in md.topics]
        if missing:
            c.close()
            return {"error": f"topics not created yet: {', '.join(missing)}"}
        # stage 1: Spark keeps its own offsets in the checkpoint (last line of the newest offsets file)
        files = sorted(glob.glob(f"{lake}/_checkpoints/validate/offsets/[0-9]*"), key=lambda p: int(os.path.basename(p)))
        done = json.loads(open(files[-1]).read().strip().splitlines()[-1]).get(TOPIC_REQUESTS, {}) if files else {}
        parts = md.topics[TOPIC_REQUESTS].partitions
        end = {p: c.get_watermark_offsets(TopicPartition(TOPIC_REQUESTS, p), timeout=3)[1] for p in parts}
        out["awaiting_validation"] = int(sum(max(0, end[p] - int(done.get(str(p), 0))) for p in parts))
        # stage 2: the generators' consumer group commits after each finished batch
        parts = md.topics[TOPIC_VALIDATED].partitions
        tps = [TopicPartition(TOPIC_VALIDATED, p) for p in parts]
        com = {tp.partition: tp.offset for tp in c.committed(tps, timeout=3)}
        lag = 0
        for p in parts:
            lo, hi = c.get_watermark_offsets(TopicPartition(TOPIC_VALIDATED, p), timeout=3)
            lag += hi - (com[p] if com[p] >= 0 else lo)
        out["awaiting_gpu"] = int(lag)
        c.close()
        return out
    except FileNotFoundError:  # no bootstrap.txt: the broker is stopped (normal for a saved run)
        return {"error": "Kafka not running, live queue unavailable"}
    except Exception as e:  # noqa: BLE001
        return {"error": f"Kafka not reachable ({type(e).__name__})"}


def pick_bin(span):
    for b in BIN_CHOICES:
        if span / b <= 90:
            return b
    return BIN_CHOICES[-1]


def pct(x, q):
    return float(np.percentile(x, q)) if len(x) else None


def build(lake, run_id=None, gpu_dollars_per_hour=None):
    req = read_delta(lake, "requests", ["request_id", "run_id", "ts", "validated_ts", "reason", "task"])
    rep = read_delta(lake, "reports", ["request_id", "run_id", "ts", "validated_ts", "gen_start_ts", "gen_end_ts",
                                       "gpu_seconds", "worker", "gpu", "task", "subject", "sample", "draft",
                                       "attempt", "n_deliveries", "batch_size"])
    dead = read_delta(lake, "dead_letters", ["request_id", "run_id", "ts", "stage", "reason", "failed_ts"])
    if run_id:
        req, rep, dead = (d[d.run_id == run_id] for d in (req, rep, dead))
    now = time.time()

    k = {"received": int(req.request_id.nunique()) if len(req) else 0,
         "finished": int(len(rep)), "dead": int(dead.request_id.nunique()) if len(dead) else 0}
    k["in_flight"] = max(0, k["received"] - k["finished"] - k["dead"])
    lat = (rep.gen_end_ts - rep.ts).to_numpy() if len(rep) else np.array([])
    k["lat_p50"], k["lat_p95"] = pct(lat, 50), pct(lat, 95)
    k["gpu_s_per_report"] = float(rep.gpu_seconds.mean()) if len(rep) else None
    k["gpu_hours"] = float(rep.gpu_seconds.sum() / 3600) if len(rep) else 0.0
    k["retried"] = int((rep.attempt > 0).sum()) if len(rep) else 0
    k["dup_deliveries"] = int((rep.n_deliveries > 1).sum()) if len(rep) else 0
    k["cost_per_1k"] = (k["gpu_s_per_report"] * 1000 / 3600 * gpu_dollars_per_hour
                        if gpu_dollars_per_hour and k["gpu_s_per_report"] else None)
    k["gpu_names"] = sorted(set(rep.gpu.dropna())) if len(rep) else []

    series = {}
    if len(req):
        t0 = float(req.ts.min())
        t_end = float(max([req.ts.max()] + ([rep.gen_end_ts.max()] if len(rep) else [])
                          + ([dead.failed_ts.max()] if len(dead) else [])))
        b = pick_bin(max(t_end - t0, 1))
        nb = int(math.ceil((t_end - t0) / b)) + 1
        edges = t0 + np.arange(nb + 1) * b

        def per_bin(t):
            return np.histogram(t, bins=edges)[0] if len(t) else np.zeros(nb, int)

        recv = per_bin(req.drop_duplicates("request_id").ts.to_numpy())
        fin = per_bin(rep.gen_end_ts.to_numpy())
        dd = per_bin(dead.drop_duplicates("request_id").failed_ts.to_numpy())
        in_sys = np.cumsum(recv) - np.cumsum(fin) - np.cumsum(dd)
        p50, p95 = [], []
        idx = np.digitize(rep.gen_end_ts.to_numpy(), edges) - 1 if len(rep) else np.array([])
        for i in range(nb):
            x = lat[idx == i] if len(rep) else []
            p50.append(pct(x, 50)), p95.append(pct(x, 95))
        # a rate over an interval that has not finished yet would read as a sudden drop: leave it out
        full = edges[1:] <= t_end

        def rate(c):
            return [round(float(v) / b * 60, 2) if f else None for v, f in zip(c, full)]

        series = {"bin_s": b, "t": [float(e - t0) for e in edges[:-1]],
                  "received": rate(recv), "finished": rate(fin),
                  "in_system": in_sys.astype(int).tolist(),
                  "p50": [v if f else None for v, f in zip(p50, full)],
                  "p95": [v if f else None for v, f in zip(p95, full)]}

    reasons = (dead.drop_duplicates("request_id").groupby(["stage", "reason"]).size()
               .sort_values(ascending=False).reset_index(name="n").to_dict("records")) if len(dead) else []
    workers = (rep.groupby("worker").agg(n=("request_id", "size"), gpu_s=("gpu_seconds", "mean"))
               .reset_index().sort_values("n", ascending=False).to_dict("records")) if len(rep) else []
    tasks = (rep.groupby("task").agg(n=("request_id", "size"), gpu_s=("gpu_seconds", "mean"))
             .reset_index().sort_values("n", ascending=False).to_dict("records")) if len(rep) else []
    recent = (rep.sort_values("gen_end_ts", ascending=False).head(15)
              [["gen_end_ts", "task", "subject", "sample", "worker", "draft"]].to_dict("records")) if len(rep) else []
    return {"generated": now, "lake": lake, "run_id": run_id, "kpi": k, "series": series,
            "reasons": reasons, "workers": workers, "tasks": tasks, "recent": recent,
            "kafka": kafka_backlog(lake)}


def render(d, refresh):
    data = json.dumps(d, default=lambda o: None if isinstance(o, float) and math.isnan(o) else str(o))
    tpl = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "dashboard_template.html")).read()
    meta = f'<meta http-equiv="refresh" content="{refresh}">' if refresh else ""
    return (tpl.replace("/*__DATA__*/null", data.replace("</", "<\\/"))
            .replace("<!--__REFRESH__-->", meta)
            .replace("__SUBTITLE__", html.escape(
                f"lake: {d['lake']}" + (f"  ·  run {d['run_id']}" if d["run_id"] else "  ·  all runs"))))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lake", default=LAKE)
    ap.add_argument("--run-id", default=None)
    ap.add_argument("--out", default=f"{ROOT}/dashboard/index.html")
    ap.add_argument("--watch", type=int, default=0, metavar="SECONDS")
    ap.add_argument("--gpu-dollars-per-hour", type=float, default=None,
                    help="price of one GPU-hour, to show cost per 1,000 reports")
    args = ap.parse_args()
    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    while True:
        d = build(args.lake, args.run_id, args.gpu_dollars_per_hour)
        tmp = args.out + ".tmp"
        with open(tmp, "w") as f:
            f.write(render(d, args.watch))
        os.replace(tmp, args.out)  # atomic: the browser never reads a half-written page
        print(f"{time.strftime('%H:%M:%S')} wrote {args.out}: {d['kpi']['received']} received, "
              f"{d['kpi']['finished']} finished, {d['kpi']['dead']} dead-lettered", flush=True)
        if not args.watch:
            break
        time.sleep(args.watch)


if __name__ == "__main__":
    main()
