"""Accounting for one or more replay runs: did every request end in a draft or a clear error?

Reads the replay log(s) (what was sent) and the Delta tables (what came out), then reports
    - outcome of every sent request: report / dead-letter (by reason) / unaccounted (= silence)
    - duplicate rows in lake/reports (must be 0)
    - latency from upload to finished draft (p50 / p95 / max) and GPU seconds per report
Exit code 1 if any request is unaccounted or a report is duplicated.

    python pipeline/accounting.py --log runs/e2e/replay.jsonl [--wait 120]
"""
import argparse
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import LAKE  # noqa: E402
from spark_common import spark_session  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402


def load(spark, name):
    path = f"{LAKE}/{name}"
    return spark.read.format("delta").load(path) if os.path.exists(f"{path}/_delta_log") else None


def outcome_counts(spark, sent):
    reports, dead = load(spark, "reports"), load(spark, "dead_letters")
    ids = sent.select("request_id", "kind").dropDuplicates(["request_id"])
    j = ids
    if reports is not None:
        j = j.join(reports.select("request_id").distinct().withColumn("has_report", F.lit(1)), "request_id", "left")
    else:
        j = j.withColumn("has_report", F.lit(None))
    if dead is not None:
        dl = dead.groupBy("request_id").agg(F.first("reason").alias("dead_reason"))
        j = j.join(dl, "request_id", "left")
    else:
        j = j.withColumn("dead_reason", F.lit(None).cast("string"))
    return j.withColumn("outcome", F.when(F.col("has_report") == 1, "report")
                        .when(F.col("dead_reason").isNotNull(), F.concat(F.lit("dead:"), "dead_reason"))
                        .otherwise("UNACCOUNTED"))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--log", nargs="+", required=True)
    ap.add_argument("--wait", type=int, default=0, help="poll up to this many seconds for stragglers")
    ap.add_argument("--out", default=None, help="write the summary JSON here")
    args = ap.parse_args()
    spark = spark_session("neurostream-accounting", master="local[2]")
    sent = spark.read.json(args.log)
    run_ids = [r.run_id for r in sent.select("run_id").distinct().collect()]

    deadline = time.time() + args.wait
    while True:
        j = outcome_counts(spark, sent).cache()
        missing = j.filter(F.col("outcome") == "UNACCOUNTED").count()
        if missing == 0 or time.time() > deadline:
            break
        j.unpersist()
        time.sleep(5)

    summary = {"run_ids": run_ids, "sent_unique": j.count(),
               "sent_by_kind": {r["kind"]: r["count"] for r in sent.groupBy("kind").count().collect()},
               "outcomes": {r["outcome"]: r["count"] for r in j.groupBy("outcome").count().collect()},
               "by_kind_and_outcome": [r.asDict() for r in j.groupBy("kind", "outcome").count().orderBy("kind").collect()]}

    reports = load(spark, "reports")
    if reports is not None:
        rep = reports.filter(F.col("run_id").isin(run_ids))
        summary["report_rows"] = rep.count()
        summary["duplicate_report_rows"] = summary["report_rows"] - rep.select("request_id").distinct().count()
        summary["requests_delivered_more_than_once"] = rep.filter("n_deliveries > 1").count()
        lat = rep.select((F.col("gen_end_ts") - F.col("ts")).alias("latency"), "gpu_seconds",
                         (F.col("validated_ts") - F.col("ts")).alias("validate_delay"))
        q = lat.approxQuantile(["latency", "gpu_seconds", "validate_delay"], [0.5, 0.95, 1.0], 0.001)
        summary["latency_s"] = dict(zip(["p50", "p95", "max"], [round(x, 3) for x in q[0]]))
        summary["gpu_seconds_per_report"] = dict(zip(["p50", "p95", "max"], [round(x, 3) for x in q[1]]))
        summary["upload_to_validated_s"] = dict(zip(["p50", "p95", "max"], [round(x, 3) for x in q[2]]))
        summary["by_worker"] = {r["worker"]: r["count"] for r in rep.groupBy("worker").count().collect()}
    hist = load(spark, "results_history")
    if hist is not None:
        summary["result_messages_including_duplicates"] = hist.filter(F.col("run_id").isin(run_ids)).count()

    ok = summary["outcomes"].get("UNACCOUNTED", 0) == 0 and summary.get("duplicate_report_rows", 0) == 0
    summary["PASS"] = ok
    print(json.dumps(summary, indent=2))
    if args.out:
        with open(args.out, "w") as f:
            json.dump(summary, f, indent=2)
    spark.stop()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
