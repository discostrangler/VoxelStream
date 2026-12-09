"""Export the recorded run's Delta tables, Spark streaming checkpoints and failure-test results
for the demo site -> demo/site/data/lake.json. Read-only. Run in the neurostream-spark env.
"""
import glob
import json
import math
import os

from deltalake import DeltaTable

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LAKE = os.environ.get("RUN", f"{ROOT}/demo/recorded_run") + "/lake"
OUT = os.environ.get("OUT", f"{ROOT}/demo/site/data") + "/lake.json"
METRICS = ["numOutputRows", "numFiles", "numOutputBytes", "numSourceRows", "numTargetRowsInserted",
           "numTargetRowsUpdated", "numTargetFilesAdded", "numTargetBytesAdded", "executionTimeMs", "scanTimeMs",
           "rewriteTimeMs"]
TABLE_ROLE = {
    "requests": "Every upload Spark validated or rejected, appended once per micro-batch (audit log).",
    "results_history": "Every draft message the GPU workers published, duplicates included (append-only).",
    "reports": "One row per request: MERGE on request_id, so a draft delivered twice stays one report.",
    "dead_letters": "Every request that failed, with the stage and the reason.",
}


def clean(v):
    if v is None:
        return None
    if isinstance(v, float):
        return None if math.isnan(v) else round(v, 4)
    if hasattr(v, "item"):
        return clean(v.item())
    if hasattr(v, "isoformat"):
        return v.isoformat()
    return v


def table(name):
    dt = DeltaTable(f"{LAKE}/{name}")
    hist = []
    for h in sorted(dt.history(), key=lambda h: h["version"]):
        m = h.get("operationMetrics") or {}
        hist.append({"version": h["version"], "ts": h["timestamp"], "operation": h["operation"],
                     "params": {k: v for k, v in (h.get("operationParameters") or {}).items() if k in ("mode", "predicate")},
                     "metrics": {k: int(m[k]) for k in METRICS if k in m}})
    files = dt.get_add_actions(flatten=True).to_pandas()
    fields = [{"name": f.name, "type": str(f.type.type if hasattr(f.type, "type") else f.type), "nullable": f.nullable}
              for f in dt.schema().fields]
    df = dt.to_pandas()
    return {"name": name, "role": TABLE_ROLE[name], "version": dt.version(), "rows": len(df),
            "files": len(files), "bytes": int(files["size_bytes"].sum()), "schema": fields,
            "history": hist, "_df": df}


def checkpoint(name):
    d = f"{LAKE}/_checkpoints/{name}"
    qid = json.loads(open(f"{d}/metadata").read())["id"]
    batches = []
    for f in sorted(glob.glob(f"{d}/offsets/*"), key=lambda p: int(os.path.basename(p))):
        b = int(os.path.basename(f))
        lines = open(f).read().splitlines()
        meta, offs = json.loads(lines[1]), json.loads(lines[2])
        batches.append({"batch": b, "ts": meta["batchTimestampMs"], "watermark": meta.get("batchWatermarkMs", 0),
                        "offsets": offs, "committed": os.path.exists(f"{d}/commits/{b}")})
    # rows read per batch = offset delta per topic-partition
    prev = {}
    for b in batches:
        n = 0
        for t, parts in b["offsets"].items():
            for p, o in parts.items():
                n += o - prev.get((t, p), 0)
                prev[(t, p)] = o
        b["rows_in"] = n
    state = f"{d}/state"
    return {"query": name, "id": qid, "batches": batches, "shuffle_partitions": 4,
            "state_bytes": sum(os.path.getsize(p) for p in glob.glob(f"{state}/**/*", recursive=True) if os.path.isfile(p)),
            "state_store": "HDFSBackedStateStoreProvider" if os.path.isdir(state) else None}


tables = {n: table(n) for n in ["requests", "results_history", "reports", "dead_letters"]}

# validate: rows written per batch, and how many passed vs rejected
req = tables["requests"]["_df"]
per_batch = req.groupby("batch_id").agg(rows=("request_id", "size"), rejected=("reason", lambda s: int(s.notna().sum())))
validate = checkpoint("validate")
for b in validate["batches"]:
    r = per_batch.loc[b["batch"]] if b["batch"] in per_batch.index else None
    b["rows_out"] = int(r["rows"]) if r is not None else 0
    b["rejected"] = int(r["rejected"]) if r is not None else 0
sink = checkpoint("sink")

rep = tables["reports"]["_df"]
reports = []
for r in rep.sort_values("ts").itertuples():
    reports.append({"id": r.request_id[:8], "request_id": r.request_id, "draft": r.draft, "worker": r.worker,
                    "gpu": r.gpu, "attempt": int(r.attempt), "n_deliveries": int(r.n_deliveries),
                    "gpu_seconds": clean(r.gpu_seconds), "partition": int(r.kafka_partition), "offset": int(r.kafka_offset),
                    "ts": clean(r.ts), "validated_ts": clean(r.validated_ts), "fetched_ts": clean(r.fetched_ts),
                    "gen_start_ts": clean(r.gen_start_ts), "gen_end_ts": clean(r.gen_end_ts),
                    "stored_ts": clean(r.kafka_ts.timestamp()), "run_id": r.run_id, "model_version": r.model_version})

dead = []
for r in tables["dead_letters"]["_df"].sort_values("ts").itertuples():
    dead.append({"id": r.request_id[:8], "request_id": r.request_id, "stage": r.stage, "reason": r.reason,
                 "detail": r.detail, "ts": clean(r.ts), "failed_ts": clean(r.failed_ts), "worker": r.worker,
                 "run_id": r.run_id, "subject": clean(r.subject), "sample": r.sample, "task": r.task})

failures = []
for f in sorted((glob.glob(f"{ROOT}/bench/out/failure_tests/original/failure_*/result.json") or glob.glob(f"{ROOT}/runs/failure_*/result.json"))):
    name = os.path.basename(os.path.dirname(f))[len("failure_"):-len("_20261204_175843")]
    failures.append({"name": name, "run": os.path.basename(os.path.dirname(f)), "result": json.load(open(f))})

for t in tables.values():
    t.pop("_df")
json.dump({"tables": list(tables.values()), "spark": [validate, sink], "reports": reports, "dead": dead,
           "failures": failures}, open(OUT, "w"), separators=(",", ":"), default=clean)
print({t["name"]: (t["version"], t["rows"], t["files"]) for t in tables.values()})
print("validate batches", len(validate["batches"]), "sink batches", len(sink["batches"]))
print("reports", len(reports), "dead", len(dead), "failures", [f["name"] for f in failures])
print(os.path.getsize(OUT), "bytes")
