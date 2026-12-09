"""Spark Structured Streaming: the read models (CQRS) in Delta Lake, built from the event log.

    events          every envelope once (MERGE insert-only on event_id: re-emitted duplicates vanish)
    study_status    latest lifecycle state per study, from the compacted study.state topic (MERGE on seq)
    reports         one row per study: the first accepted DraftGenerated wins, n_deliveries counts the rest
    pending_drafts  every DraftGenerated as received; a draft becomes a report only once study.state shows the
                    orchestrator accepted it (state GENERATED/COMPLETED at that attempt), or the study already has
                    a report (a repeat delivery). Forged or refused drafts stay parked here, never in reports.
    dead_letters    one row per dead study (StudyDeadLettered, latest attempt), with stage and reason; a study a
                    reviewer requeued leaves this table until it dies again
    reviews         every review event (ReviewRequested and the reviewers' decisions): the review queue's history
                    and the feedback a policy or a fine-tune learns from. A report stores the reviewer's edited
                    text when there is one (draft), the model's own text (model_draft) and how it was reviewed.
    dlq             everything the orchestrator or a worker refused, as received
After a MERGE inserts new reports it publishes DraftStored(delta_version) for each, which is what
moves a study to COMPLETED. Every write is keyed or transactional, so a restarted batch is harmless.

    python events/lake_writer.py [--once]
"""
import argparse
import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(os.path.dirname(HERE), "pipeline")]
import envelope as E  # noqa: E402
from common import bootstrap  # noqa: E402
from spark_common import spark_session  # noqa: E402
from delta.tables import DeltaTable  # noqa: E402
from pyspark.sql import Window, functions as F  # noqa: E402
from pyspark.sql.types import BooleanType, StructField, StructType  # noqa: E402

LAKE = os.environ.get("NS_LAKE", os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "lake_events"))
J = F.get_json_object


def upsert(spark, df, name, on, matched=None, condition=None):
    path = f"{LAKE}/{name}"
    if not DeltaTable.isDeltaTable(spark, path):
        df.write.format("delta").save(path)
        return
    m = DeltaTable.forPath(spark, path).alias("t").merge(df.alias("s"), on)
    if matched:
        m = m.whenMatchedUpdate(condition=condition, set=matched) if isinstance(matched, dict) else m.whenMatchedUpdateAll(condition=condition)
    m.whenNotMatchedInsertAll().execute()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--trigger", default="2 seconds")
    args = ap.parse_args()
    bs = bootstrap()
    spark = spark_session("neurostream-lake-writer")
    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")  # reports gained review columns
    src = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", bs)
           .option("subscribe", f"{E.TOPIC_EVENTS},{E.TOPIC_STATE},{E.TOPIC_DLQ}")
           .option("startingOffsets", "earliest").option("failOnDataLoss", "false").load()
           .select("topic", "partition", "offset", F.col("timestamp").alias("kafka_ts"),
                   F.col("value").cast("string").alias("v")))

    def sink(batch, batch_id):
        # reports + DraftStored first: they are what completes a study, so they should not wait behind
        # the full-table MERGEs into events / study_status. A draft is stored only once the orchestrator has
        # accepted it, so a draft whose GENERATED state lands in this batch is stored here, otherwise next batch.
        clock = {"t": time.time()}
        timing = {"batch": batch_id}

        def lap(name):  # seconds spent in each section of this micro-batch, printed as one JSON line
            now = time.time(); timing[name] = round(now - clock["t"], 2); clock["t"] = now

        batch.persist()
        timing["rows"] = batch.count()
        lap("read")
        ev = (batch.filter(F.col("topic") == E.TOPIC_EVENTS)
              .select(J("v", "$.event_id").alias("event_id"), J("v", "$.type").alias("type"),
                      J("v", "$.request_id").alias("request_id"), J("v", "$.causation_id").alias("causation_id"),
                      J("v", "$.attempt").cast("int").alias("attempt"), J("v", "$.producer").alias("producer"),
                      J("v", "$.ts").cast("double").alias("ts"), J("v", "$.payload").alias("payload"),
                      "partition", "offset", "kafka_ts")
              .filter(F.col("event_id").isNotNull()).dropDuplicates(["event_id"]).persist())  # read by 4 writes below
        gen = (ev.filter(F.col("type") == "DraftGenerated")
               .select("request_id", "attempt", F.col("event_id").alias("generated_event_id"), "ts",
                       *[J("payload", f"$.{c}").alias(c) for c in ["worker", "gpu", "draft", "model_version", "split", "sample", "task"]],
                       *[J("payload", f"$.{c}").cast("int").alias(c) for c in ["subject", "chat_idx", "batch_size"]],
                       J("payload", "$.gpu_seconds").cast("double").alias("gpu_seconds"),
                       J("payload", "$.started_ts").cast("double").alias("started_ts")))
        st = (batch.filter(F.col("topic") == E.TOPIC_STATE)
              .select(*[J("v", f"$.{c}").alias(c) for c in ["request_id", "state", "worker", "last_event_id", "last_type"]],
                      *[J("v", f"$.{c}").cast("int").alias(c) for c in ["attempt", "seq", "n_generated", "n_benign_repeats", "n_rejected",
                                                                         "n_requeues"]],
                      *[J("v", f"$.{c}").cast("double").alias(c) for c in ["updated_ts", "first_ts"]],
                      J("v", "$.review").alias("review"), J("v", "$.review_flags").alias("review_flags")))
        # review decisions first: a report built in this batch may need the reviewer's edited text
        rv_new = (ev.filter(F.col("type").isin("ReviewRequested", *E.REVIEW_ACTIONS))
                  .select("request_id", "attempt", "event_id", "type", "ts", "producer", "causation_id",
                          *[J("payload", f"$.{c}").alias(c) for c in ["reviewer", "review_id", "draft", "reason", "note", "flags"]]))
        rvpath = f"{LAKE}/reviews"
        if not rv_new.isEmpty():
            upsert(spark, rv_new, "reviews", "t.event_id = s.event_id")
        lap("reviews")
        if not gen.isEmpty():
            upsert(spark, gen.dropDuplicates(["generated_event_id"]), "pending_drafts", "t.generated_event_id = s.generated_event_id")
        ppath, path = f"{LAKE}/pending_drafts", f"{LAKE}/reports"
        if DeltaTable.isDeltaTable(spark, ppath):
            pending = spark.read.format("delta").load(ppath)
            # the orchestrator's verdict: latest state per study, from the table and from this batch
            spath = f"{LAKE}/study_status"
            known = st.select("request_id", "state", "attempt", "seq")
            if DeltaTable.isDeltaTable(spark, spath):
                known = known.unionByName(spark.read.format("delta").load(spath).select("request_id", "state", "attempt", "seq"))
            latest_st = (known.withColumn("rn", F.row_number().over(Window.partitionBy("request_id").orderBy(F.desc("seq"))))
                         .filter("rn = 1").select("request_id", F.col("state").alias("st_state"), F.col("attempt").alias("st_attempt")))
            have = spark.read.format("delta").load(path).select("request_id").withColumn("has_report", F.lit(True)) \
                if DeltaTable.isDeltaTable(spark, path) else None
            cand = pending.join(latest_st, "request_id", "left")
            if have is not None:
                cand = cand.join(have, "request_id", "left")
            else:
                cand = cand.withColumn("has_report", F.lit(None).cast("boolean"))
            ok = cand.filter(F.col("has_report") | (F.col("st_state").isin("GENERATED", "COMPLETED") & (F.col("st_attempt") == F.col("attempt"))))
            # collect before writing: Delta re-caches DataFrames that read the tables it is about to change
            acc_rows = ok.select(*pending.columns, F.coalesce("has_report", F.lit(False)).alias("has_report")).collect()
        else:
            acc_rows = []
        timing["accepted_drafts"] = len(acc_rows)
        if acc_rows:
            acc = spark.createDataFrame(acc_rows, StructType(pending.schema.fields + [StructField("has_report", BooleanType())]))
            acc = acc.withColumn("model_draft", F.col("draft"))
            if DeltaTable.isDeltaTable(spark, rvpath):  # the latest approve / edit of the accepted attempt
                dec = (spark.read.format("delta").load(rvpath).filter(F.col("type").isin("ReviewApproved", "ReviewEdited"))
                       .withColumn("rn", F.row_number().over(Window.partitionBy("request_id", "attempt").orderBy(F.desc("ts"))))
                       .filter("rn = 1").select("request_id", "attempt", F.col("type").alias("rv_type"),
                                                F.col("draft").alias("rv_draft"), "reviewer"))
                acc = (acc.join(dec, ["request_id", "attempt"], "left")
                       .withColumn("draft", F.when(F.col("rv_type") == "ReviewEdited", F.col("rv_draft")).otherwise(F.col("draft")))
                       .withColumn("review", F.when(F.col("rv_type") == "ReviewEdited", "edited")
                                   .when(F.col("rv_type") == "ReviewApproved", "approved").otherwise("auto"))
                       .drop("rv_type", "rv_draft"))
            else:
                acc = acc.withColumn("review", F.lit("auto")).withColumn("reviewer", F.lit(None).cast("string"))
            w = Window.partitionBy("request_id")
            first = (acc.drop("has_report").withColumn("n_deliveries", F.count("*").over(w).cast("long"))
                     .withColumn("rn", F.row_number().over(w.orderBy("ts"))).filter("rn = 1").drop("rn"))
            new_rows = [r for r in acc_rows if not r["has_report"]]
            new_ids = {r["request_id"] for r in new_rows}
            rows = [r for r in first.select("request_id", "attempt", "generated_event_id").collect() if r["request_id"] in new_ids]
            new = spark.createDataFrame(rows, "request_id string, attempt int, generated_event_id string")
            upsert(spark, first, "reports", "t.request_id = s.request_id", matched={"n_deliveries": "t.n_deliveries + s.n_deliveries"})
            version = DeltaTable.forPath(spark, path).history(1).collect()[0]["version"]
            done = spark.createDataFrame([(r["generated_event_id"],) for r in acc_rows], "generated_event_id string")
            DeltaTable.forPath(spark, ppath).alias("t").merge(done.alias("s"), "t.generated_event_id = s.generated_event_id").whenMatchedDelete().execute()
            if rows:
                eid = F.substring(F.sha2(F.concat_ws("|", "request_id", F.lit("DraftStored"), F.col("attempt").cast("string"), F.lit("")), 256), 1, 32)
                stored = new.select(F.col("request_id").alias("key"), F.to_json(F.struct(
                    eid.alias("event_id"), F.lit("DraftStored").alias("type"), F.lit(E.SCHEMA_VERSION).alias("schema_version"),
                    "request_id", F.col("generated_event_id").alias("causation_id"), "attempt", F.lit("lake-writer").alias("producer"),
                    (F.unix_micros(F.current_timestamp()) / 1e6).alias("ts"),
                    F.struct(F.lit("reports").alias("table"), F.lit(int(version)).alias("delta_version")).alias("payload"))).alias("value"))
                stored.write.format("kafka").option("kafka.bootstrap.servers", bs).option("topic", E.TOPIC_EVENTS).save()
        lap("reports_and_stored")

        if not ev.isEmpty():
            upsert(spark, ev, "events", "t.event_id = s.event_id")
        lap("events")

        if not st.isEmpty():
            latest = st.withColumn("rn", F.row_number().over(Window.partitionBy("request_id").orderBy(F.desc("seq")))).filter("rn = 1").drop("rn")
            upsert(spark, latest, "study_status", "t.request_id = s.request_id", matched=True, condition="s.seq > t.seq")
        lap("study_status")

        dead = (ev.filter(F.col("type") == "StudyDeadLettered")
                .select("request_id", "attempt", F.col("event_id").alias("dead_event_id"), "causation_id", "ts",
                        *[J("payload", f"$.{c}").alias(c) for c in ["stage", "reason", "detail"]]))
        if not dead.isEmpty():  # a requeued study can die again at a later attempt: keep the latest
            dead = dead.withColumn("rn", F.row_number().over(Window.partitionBy("request_id").orderBy(F.desc("attempt")))).filter("rn = 1").drop("rn")
            upsert(spark, dead, "dead_letters", "t.request_id = s.request_id", matched=True, condition="s.attempt > t.attempt")
        requeued = ev.filter(F.col("type") == "StudyRequeued").groupBy("request_id").agg(F.max("attempt").alias("attempt"))
        if not requeued.isEmpty() and DeltaTable.isDeltaTable(spark, f"{LAKE}/dead_letters"):
            (DeltaTable.forPath(spark, f"{LAKE}/dead_letters").alias("t").merge(requeued.alias("s"), "t.request_id = s.request_id")
             .whenMatchedDelete(condition="t.attempt <= s.attempt").execute())
        lap("dead_letters")

        dlq = batch.filter(F.col("topic") == E.TOPIC_DLQ).select("partition", "offset", "kafka_ts", F.col("v").alias("value"))
        if not dlq.isEmpty():
            (dlq.write.format("delta").mode("append").option("txnAppId", "lake-writer-dlq").option("txnVersion", batch_id)
             .save(f"{LAKE}/dlq"))
        lap("dlq")
        ev.unpersist()
        batch.unpersist()
        print(json.dumps({"lake_writer_batch": timing}), flush=True)

    w = src.writeStream.foreachBatch(sink).option("checkpointLocation", f"{LAKE}/_checkpoints/lake_writer")
    w = w.trigger(availableNow=True) if args.once else w.trigger(processingTime=args.trigger)
    q = w.start()
    print("lake_writer running", flush=True)
    q.awaitTermination()


if __name__ == "__main__":
    main()
