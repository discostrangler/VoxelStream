"""Spark Structured Streaming: `results` + `dead-letter` topics -> Delta Lake tables.

    lake/results_history   every result message as received (retries and duplicates included)
    lake/reports           one row per request_id: the finished draft (MERGE, idempotent)
    lake/dead_letters      every request that could not be served, with stage and reason

A request answered twice (worker killed after publishing, or a duplicate upload) still ends as one
row in lake/reports; the history table keeps the full record. Checkpointed, so restarts resume.

    python pipeline/results_sink.py           # runs until killed
    python pipeline/results_sink.py --once    # drain, then exit
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import LAKE, TOPIC_DEAD, TOPIC_RESULTS, bootstrap  # noqa: E402
from spark_common import spark_session  # noqa: E402
from delta.tables import DeltaTable  # noqa: E402
from pyspark.sql import Window, functions as F, types as T  # noqa: E402

RESULT_SCHEMA = T.StructType([
    T.StructField("request_id", T.StringType()), T.StructField("attempt", T.IntegerType()),
    T.StructField("subject", T.IntegerType()), T.StructField("split", T.StringType()),
    T.StructField("sample", T.StringType()), T.StructField("task", T.StringType()),
    T.StructField("chat_idx", T.IntegerType()), T.StructField("model_version", T.StringType()),
    T.StructField("run_id", T.StringType()), T.StructField("status", T.StringType()),
    T.StructField("draft", T.StringType()), T.StructField("worker", T.StringType()),
    T.StructField("gpu", T.StringType()), T.StructField("batch_size", T.IntegerType()),
    T.StructField("ts", T.DoubleType()), T.StructField("validated_ts", T.DoubleType()),
    T.StructField("fetched_ts", T.DoubleType()), T.StructField("gen_start_ts", T.DoubleType()),
    T.StructField("gen_end_ts", T.DoubleType()), T.StructField("gpu_seconds", T.DoubleType()),
    T.StructField("kafka_partition", T.IntegerType()), T.StructField("kafka_offset", T.LongType()),
])
DEAD_SCHEMA = T.StructType([
    T.StructField("request_id", T.StringType()), T.StructField("attempt", T.IntegerType()),
    T.StructField("subject", T.IntegerType()), T.StructField("sample", T.StringType()),
    T.StructField("task", T.StringType()), T.StructField("run_id", T.StringType()),
    T.StructField("ts", T.DoubleType()), T.StructField("stage", T.StringType()),
    T.StructField("reason", T.StringType()), T.StructField("detail", T.StringType()),
    T.StructField("failed_ts", T.DoubleType()), T.StructField("worker", T.StringType()),
])


def ensure_reports(spark):
    path = f"{LAKE}/reports"
    if not DeltaTable.isDeltaTable(spark, path):
        cols = T.StructType(RESULT_SCHEMA.fields + [T.StructField("kafka_ts", T.TimestampType()),
                                                    T.StructField("n_deliveries", T.LongType())])
        spark.createDataFrame([], cols).write.format("delta").save(path)
    return path


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--trigger", default="2 seconds")
    args = ap.parse_args()
    spark = spark_session("neurostream-sink")
    reports = ensure_reports(spark)

    src = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", bootstrap())
           .option("subscribe", f"{TOPIC_RESULTS},{TOPIC_DEAD}")
           .option("startingOffsets", "earliest")
           .option("failOnDataLoss", "false")
           .load()
           .select("topic", F.col("value").cast("string").alias("v"), F.col("timestamp").alias("kafka_ts")))

    def sink(batch, batch_id):
        batch.persist()
        res = (batch.filter(F.col("topic") == TOPIC_RESULTS)
               .select(F.from_json("v", RESULT_SCHEMA).alias("r"), "kafka_ts").select("r.*", "kafka_ts"))
        dead = (batch.filter(F.col("topic") == TOPIC_DEAD)
                .select(F.from_json("v", DEAD_SCHEMA).alias("d"), "kafka_ts").select("d.*", "kafka_ts"))
        res.write.format("delta").mode("append").save(f"{LAKE}/results_history")
        dead.write.format("delta").mode("append").save(f"{LAKE}/dead_letters")

        # one row per request: the earliest finished delivery wins (the first draft the radiologist sees),
        # and n_deliveries counts how many times the same request came back (duplicates / retries)
        w = Window.partitionBy("request_id").orderBy("kafka_ts")
        latest = (res.filter(F.col("status") == "ok")
                  .withColumn("n_deliveries", F.count("*").over(Window.partitionBy("request_id")))
                  .withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn"))
        t = DeltaTable.forPath(spark, reports)
        (t.alias("t").merge(latest.alias("s"), "t.request_id = s.request_id")
         .whenMatchedUpdate(set={"n_deliveries": "t.n_deliveries + s.n_deliveries"})
         .whenNotMatchedInsertAll()
         .execute())
        batch.unpersist()

    w = src.writeStream.foreachBatch(sink).option("checkpointLocation", f"{LAKE}/_checkpoints/sink")
    w = w.trigger(availableNow=True) if args.once else w.trigger(processingTime=args.trigger)
    q = w.start()
    print("results_sink running", flush=True)
    q.awaitTermination()


if __name__ == "__main__":
    main()
