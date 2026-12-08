"""Setup check for the NeuroStream Spark layer (Spark 4.0.1 + Delta 4.0.0 + Kafka source).

1. Structured Streaming reads the Kafka `requests` topic into a Delta table with a checkpoint.
2. More requests are produced and the stream is run again: it must resume from the checkpoint,
   so every message lands exactly once (no gaps, no re-reads).
3. Delta MERGE collapses retries (same request_id, higher attempt) into one row per request.

Needs a running broker (kafka/start_kafka.sh). Run:
    python spark/check_spark.py --workdir spark/check_run
"""
import argparse
import json
import os
import shutil
import sys
import time
import uuid

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, Window, functions as F, types as T

KAFKA_PKG = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"
TASKS = ["coco-caption", "coco-caption-previous", "coco-qa", "a-okvqa"]

REQUEST_SCHEMA = T.StructType([
    T.StructField("request_id", T.StringType()),
    T.StructField("attempt", T.IntegerType()),
    T.StructField("subject", T.IntegerType()),
    T.StructField("split", T.StringType()),
    T.StructField("sample", T.StringType()),
    T.StructField("task", T.StringType()),
    T.StructField("model_version", T.StringType()),
    T.StructField("ts", T.DoubleType()),
])


def spark_session():
    # Python workers must use the same interpreter as the driver (system python3 is 3.13)
    os.environ["PYSPARK_PYTHON"] = os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    b = (SparkSession.builder.appName("neurostream-check").master("local[8]")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.jars.ivy", os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "tools", "ivy"))
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.ui.enabled", "false"))
    return configure_spark_with_delta_pip(b, extra_packages=[KAFKA_PKG]).getOrCreate()


def produce(bs, topic, n, start):
    p = Producer({"bootstrap.servers": bs, "enable.idempotence": True, "acks": "all"})
    ids = []
    for i in range(start, start + n):
        rid = str(uuid.uuid4())
        ids.append(rid)
        req = {"request_id": rid, "attempt": 0, "subject": 1, "split": "test",
               "sample": f"sample{i:09d}", "task": TASKS[i % 4],
               "model_version": "mindllm-base", "ts": time.time()}
        p.produce(topic, key=rid, value=json.dumps(req))
    assert p.flush(30) == 0
    return ids


def drain(spark, bs, topic, table, ckpt):
    """One availableNow run: read everything new on the topic, append to Delta, stop."""
    df = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", bs)
          .option("subscribe", topic)
          .option("startingOffsets", "earliest")
          .load()
          .select(F.from_json(F.col("value").cast("string"), REQUEST_SCHEMA).alias("r"),
                  "partition", "offset")
          .select("r.*", "partition", "offset"))
    q = (df.writeStream.format("delta").option("checkpointLocation", ckpt)
         .trigger(availableNow=True).start(table))
    q.awaitTermination()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--workdir", default=os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "spark", "check_run"))
    args = ap.parse_args()
    bs = open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "kafka", "bootstrap.txt")).read().strip()
    topic = f"spark-check-{uuid.uuid4().hex[:8]}"  # fresh topic so old test messages don't count
    shutil.rmtree(args.workdir, ignore_errors=True)
    table, ckpt = f"{args.workdir}/requests_delta", f"{args.workdir}/ckpt"

    spark = spark_session()
    spark.sparkContext.setLogLevel("WARN")
    print("spark", spark.version, flush=True)

    # 1 + 2: stream, then produce more and resume from checkpoint
    ids1 = produce(bs, topic, 1000, 0)
    drain(spark, bs, topic, table, ckpt)
    n1 = spark.read.format("delta").load(table).count()
    ids2 = produce(bs, topic, 500, 1000)
    drain(spark, bs, topic, table, ckpt)
    d = spark.read.format("delta").load(table)
    n2, distinct = d.count(), d.select("request_id").distinct().count()
    ok_stream = n1 == 1000 and n2 == 1500 and distinct == 1500
    print(f"STREAM first run {n1}, after resume {n2}, distinct ids {distinct} -> "
          f"{'OK' if ok_stream else 'FAIL'}", flush=True)

    # 3: results table with retries collapsed by MERGE on request_id
    results = f"{args.workdir}/results_delta"
    res_schema = "request_id string, attempt int, task string, draft string"
    spark.createDataFrame([], res_schema).write.format("delta").save(results)
    rows = [(rid, 0, "coco-caption", "first try") for rid in ids1[:100]]
    rows += [(rid, 1, "coco-caption", "retry") for rid in ids1[:30]]   # 30 retried
    rows += [(rid, 0, "coco-caption", "first try") for rid in ids1[:10]]  # 10 exact duplicates
    batch = spark.createDataFrame(rows, res_schema)
    # keep the highest attempt per request inside the batch, then upsert
    w = Window.partitionBy("request_id").orderBy(F.desc("attempt"))
    latest = batch.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
    for _ in range(2):  # running the same batch twice must not add rows (idempotent)
        (DeltaTable.forPath(spark, results).alias("t")
         .merge(latest.alias("s"), "t.request_id = s.request_id")
         .whenMatchedUpdateAll(condition="s.attempt >= t.attempt")
         .whenNotMatchedInsertAll().execute())
    r = spark.read.format("delta").load(results)
    n, retried = r.count(), r.filter("attempt = 1").count()
    ok_merge = n == 100 and retried == 30
    print(f"MERGE rows {n} (want 100), rows at attempt 1: {retried} (want 30) -> "
          f"{'OK' if ok_merge else 'FAIL'}", flush=True)

    spark.stop()
    try:  # cleanup only; never let it block the result
        AdminClient({"bootstrap.servers": bs}).delete_topics([topic], operation_timeout=30)[topic].result(timeout=60)
    except Exception as e:
        print(f"(could not delete test topic {topic}: {e})")
    print("ALL OK" if ok_stream and ok_merge else "SOME CHECKS FAILED")


if __name__ == "__main__":
    main()
