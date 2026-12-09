"""Spark Structured Streaming, the anti-corruption layer: raw `uploads` -> envelopes on `study.events`.

For every upload it emits, in order and in one Kafka write:
    StudyUploaded   (only when the upload is well formed)
    StudyValidated  or  StudyRejected(reason)      same five checks, same order as Phase 0
Re-sent copies (same request_id + attempt) are dropped within a 10-minute watermark. Event ids are
deterministic, so if this job dies after writing but before checkpointing, the events it writes again
are exact duplicates and the orchestrator treats them as benign repeats (no second GPU job).

    python events/validator.py [--once]
"""
import argparse
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(os.path.dirname(HERE), "pipeline")]
import envelope as E  # noqa: E402
from common import ITEMS, MANIFEST, MODEL_VERSION, REQUIRED_FIELDS, TASKS, bootstrap  # noqa: E402
from spark_common import spark_session  # noqa: E402
import uploads as U  # noqa: E402
from pyspark.sql import functions as F, types as T  # noqa: E402

LAKE = os.environ.get("NS_LAKE", os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "lake_events"))
UPLOAD = T.StructType([T.StructField(n, t) for n, t in [
    ("request_id", T.StringType()), ("attempt", T.IntegerType()), ("subject", T.IntegerType()),
    ("split", T.StringType()), ("sample", T.StringType()), ("task", T.StringType()), ("chat_idx", T.IntegerType()),
    ("model_version", T.StringType()), ("ts", T.DoubleType()), ("run_id", T.StringType()), ("priority", T.StringType())]])
CHECKS = ["format", "task", "model", "scan", "item"]


def eid(rid, type_, attempt):  # must equal envelope.event_id(rid, type_, attempt, "")
    return F.substring(F.sha2(F.concat_ws("|", rid, F.lit(type_), attempt.cast("string"), F.lit("")), 256), 1, 32)


def env(type_, rid, attempt, cause, payload, now):
    return F.to_json(F.struct(eid(rid, type_, attempt).alias("event_id"), F.lit(type_).alias("type"),
                              F.lit(E.SCHEMA_VERSION).alias("schema_version"), rid.alias("request_id"),
                              cause.alias("causation_id"), attempt.alias("attempt"), F.lit("validator").alias("producer"),
                              now.alias("ts"), payload.alias("payload")), {"ignoreNullFields": "false"})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--trigger", default="1 second")
    args = ap.parse_args()
    bs = bootstrap()
    spark = spark_session("neurostream-ev-validator")
    for m in (U, sys.modules["common"]):  # the upload UDF imports these in Spark's Python workers
        spark.sparkContext.addPyFile(m.__file__)
    scans = F.broadcast(spark.read.parquet(MANIFEST).select("subject", "split", "sample").withColumn("scan_ok", F.lit(True)))
    items = F.broadcast(spark.read.parquet(ITEMS).select("subject", "split", "sample", "task", "chat_idx")
                        .withColumn("item_ok", F.lit(True)))

    raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", bs).option("subscribe", E.TOPIC_UPLOADS)
           .option("startingOffsets", "earliest").option("failOnDataLoss", "false").load()
           .select(F.col("key").cast("string").alias("kafka_key"), F.col("value").cast("string").alias("raw"),
                   F.col("timestamp").alias("kafka_ts"), "partition", "offset"))
    p = (raw.withColumn("r", F.from_json("raw", UPLOAD, {"mode": "PERMISSIVE"})).select("*", "r.*").drop("r")
         .withColumn("rid", F.coalesce("request_id", "kafka_key", F.sha2("raw", 256)))
         .withColumn("att", F.coalesce("attempt", F.lit(0)))
         .withColumn("dedup_key", F.concat_ws("#", "rid", F.col("att").cast("string")))
         .withWatermark("kafka_ts", "10 minutes").dropDuplicatesWithinWatermark(["dedup_key"]))
    complete = F.lit(True)
    for c in REQUIRED_FIELDS:
        complete = complete & F.col(c).isNotNull()
    j = (p.join(scans, ["subject", "split", "sample"], "left").join(items, ["subject", "split", "sample", "task", "chat_idx"], "left"))
    # scans uploaded through the review app are not in the broadcast catalog: checked one by one against
    # store/uploads (a Python UDF; uploads arrive one at a time, so its cost does not matter)
    up_check = F.udf(lambda s, smp, t: U.check(s, smp, t), T.StringType())
    reason = (F.when(~complete, "bad_format").when(~F.col("task").isin(TASKS), "unknown_task")
              .when(F.col("model_version") != MODEL_VERSION, "unsupported_model")
              .when(F.col("split") == U.SPLIT, up_check("subject", "sample", "task"))
              .when(F.col("scan_ok").isNull(), "scan_not_found").when(F.col("item_ok").isNull(), "unknown_item"))
    now = F.unix_micros(F.current_timestamp()) / 1e6
    j = j.withColumn("reason", reason).withColumn("now", now)

    rid, att = F.col("rid"), F.col("att")
    uploaded = env("StudyUploaded", rid, att, F.lit(None).cast("string"),
                   F.struct("subject", "split", "sample", "task", "chat_idx", "model_version", "run_id",
                            F.coalesce("priority", F.lit("routine")).alias("priority")), F.col("ts"))
    up_id = eid(rid, "StudyUploaded", att)
    raw_ptr = F.concat(F.lit("uploads/"), F.col("partition").cast("string"), F.lit("/"), F.col("offset").cast("string"))
    validated = env("StudyValidated", rid, att, up_id, F.struct(F.array(*[F.lit(c) for c in CHECKS]).alias("checks")), F.col("now"))
    rejected = env("StudyRejected", rid, att, F.when(complete, up_id).otherwise(raw_ptr),
                   F.struct("reason", F.substring("raw", 1, 1000).alias("detail")), F.col("now"))
    # one row -> an ordered array of events -> exploded in order, so Uploaded always precedes its verdict
    events = F.when(F.col("reason").isNull(), F.array(uploaded, validated)) \
              .when(complete, F.array(uploaded, rejected)).otherwise(F.array(rejected))
    out = j.select(rid.alias("key"), F.posexplode(events).alias("pos", "value")).select("key", "value")

    w = (out.writeStream.format("kafka").option("kafka.bootstrap.servers", bs).option("topic", E.TOPIC_EVENTS)
         .option("checkpointLocation", f"{LAKE}/_checkpoints/validator"))
    w = w.trigger(availableNow=True) if args.once else w.trigger(processingTime=args.trigger)
    q = w.start()
    print("ev_validator running", flush=True)
    q.awaitTermination()


if __name__ == "__main__":
    main()
