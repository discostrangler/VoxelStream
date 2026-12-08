"""Spark Structured Streaming: validate every request, route it to `validated` or `dead-letter`.

Checks, in order (the first failing one becomes the dead-letter reason):
    bad_format              not JSON, or a required field missing / wrong type
    unknown_task            task not one of the four draft types
    unsupported_model       model_version is not the one the GPU pool serves
    scan_not_found          (subject, split, sample) is not in the scan manifest
    unknown_item            scan exists but that task/chat_idx is not in the catalog
Also appends every request (with its verdict) to the Delta table lake/requests for accounting.
The query checkpoints itself, so a restart resumes where it left off.

    python pipeline/validate_stream.py            # runs until killed
    python pipeline/validate_stream.py --once     # drain what is queued, then exit
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import (ITEMS, LAKE, MANIFEST, MODEL_VERSION, REQUIRED_FIELDS, TASKS, TOPIC_DEAD,  # noqa: E402
                    TOPIC_REQUESTS, TOPIC_VALIDATED, bootstrap)
from spark_common import spark_session  # noqa: E402
from pyspark.sql import functions as F, types as T  # noqa: E402

REQUEST_SCHEMA = T.StructType([
    T.StructField("request_id", T.StringType()),
    T.StructField("attempt", T.IntegerType()),
    T.StructField("subject", T.IntegerType()),
    T.StructField("split", T.StringType()),
    T.StructField("sample", T.StringType()),
    T.StructField("task", T.StringType()),
    T.StructField("chat_idx", T.IntegerType()),
    T.StructField("model_version", T.StringType()),
    T.StructField("ts", T.DoubleType()),
    T.StructField("run_id", T.StringType()),
])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true", help="process what is queued, then stop")
    ap.add_argument("--trigger", default="1 second")
    args = ap.parse_args()
    bs = bootstrap()
    spark = spark_session("neurostream-validate")

    scans = F.broadcast(spark.read.parquet(MANIFEST).select("subject", "split", "sample")
                        .withColumn("scan_ok", F.lit(True)))
    items = F.broadcast(spark.read.parquet(ITEMS).select("subject", "split", "sample", "task", "chat_idx")
                        .withColumn("item_ok", F.lit(True)))

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", bs)
           .option("subscribe", TOPIC_REQUESTS)
           .option("startingOffsets", "earliest")
           .option("failOnDataLoss", "false")
           .load()
           .select(F.col("key").cast("string").alias("kafka_key"),
                   F.col("value").cast("string").alias("raw"),
                   F.col("timestamp").alias("kafka_ts")))
    parsed = (raw.withColumn("r", F.from_json("raw", REQUEST_SCHEMA, {"mode": "PERMISSIVE"}))
              .select("kafka_key", "raw", "kafka_ts", "r.*")
              # a re-sent request (same request_id + attempt) is dropped here, before it costs GPU time;
              # unparseable records fall back to their own key/content so they are never merged together
              .withColumn("dedup_key", F.concat_ws(
                  "#", F.coalesce("request_id", "kafka_key", F.sha2("raw", 256)),
                  F.coalesce(F.col("attempt").cast("string"), F.lit("-"))))
              .withWatermark("kafka_ts", "10 minutes")
              .dropDuplicatesWithinWatermark(["dedup_key"]))

    complete = F.lit(True)
    for c in REQUIRED_FIELDS:
        complete = complete & F.col(c).isNotNull()

    j = (parsed.join(scans, ["subject", "split", "sample"], "left")
         .join(items, ["subject", "split", "sample", "task", "chat_idx"], "left"))
    reason = (F.when(~complete, "bad_format")
              .when(~F.col("task").isin(TASKS), "unknown_task")
              .when(F.col("model_version") != MODEL_VERSION, "unsupported_model")
              .when(F.col("scan_ok").isNull(), "scan_not_found")
              .when(F.col("item_ok").isNull(), "unknown_item"))
    v = (j.withColumn("reason", reason)
         .withColumn("validated_ts", F.unix_micros(F.current_timestamp()) / 1e6))

    out_fields = ["request_id", "attempt", "subject", "split", "sample", "task", "chat_idx",
                  "model_version", "ts", "run_id", "validated_ts"]

    def route(batch, batch_id):
        batch.persist()
        good = batch.filter(F.col("reason").isNull())
        bad = batch.filter(F.col("reason").isNotNull())
        (good.select(F.col("request_id").alias("key"), F.to_json(F.struct(*out_fields)).alias("value"))
         .write.format("kafka").option("kafka.bootstrap.servers", bs).option("topic", TOPIC_VALIDATED).save())
        (bad.select(F.coalesce("request_id", "kafka_key").alias("key"),
                    F.to_json(F.struct(F.coalesce("request_id", "kafka_key").alias("request_id"),
                                       "attempt", "subject", "sample", "task", "run_id", "ts",
                                       F.lit("validate").alias("stage"), "reason",
                                       F.col("raw").alias("detail"),
                                       F.col("validated_ts").alias("failed_ts"))).alias("value"))
         .write.format("kafka").option("kafka.bootstrap.servers", bs).option("topic", TOPIC_DEAD).save())
        (batch.select(F.coalesce("request_id", "kafka_key").alias("request_id"), "attempt", "subject", "split",
                      "sample", "task", "chat_idx", "model_version", "run_id", "ts", "kafka_ts",
                      "validated_ts", "reason", F.lit(batch_id).alias("batch_id"))
         .write.format("delta").mode("append").save(f"{LAKE}/requests"))
        batch.unpersist()

    w = (v.writeStream.foreachBatch(route)
         .option("checkpointLocation", f"{LAKE}/_checkpoints/validate"))
    w = w.trigger(availableNow=True) if args.once else w.trigger(processingTime=args.trigger)
    q = w.start()
    print("validate_stream running", flush=True)
    q.awaitTermination()


if __name__ == "__main__":
    main()
