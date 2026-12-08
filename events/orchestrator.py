"""Spark Structured Streaming, stateful: the study lifecycle orchestrator.

Reads `study.events`, groups by request_id (all of one study's events share a partition, so they arrive
in order) and runs statemachine.step on each event in offset order. State lives in Spark's checkpointed
state store, so a restart resumes with every study's state intact. Publishes, in one Kafka write:
    study.events    DraftRequested / DraftRetryScheduled / StudyDeadLettered / TransitionRejected
    draft.jobs      DraftRequested commands for the GPU workers
    draft.retry.*   delayed DraftRequested commands (backoff)
    study.state     latest state per study (compacted topic, read by workers for idempotency)
    study.dlq       refused events and dead studies
A second query sends events without a request_id (unreadable envelopes) straight to study.dlq.

    python events/orchestrator.py [--once]
"""
import argparse
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(os.path.dirname(HERE), "pipeline")]
import envelope as E  # noqa: E402
from common import bootstrap  # noqa: E402
from spark_common import spark_session  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.streaming.state import GroupStateTimeout  # noqa: E402

LAKE = os.environ.get("NS_LAKE", os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "lake_events"))
OUT_SCHEMA = "topic string, key string, value string"
STATE_SCHEMA = "st string"


def lifecycle(key, pdfs, state):
    import json as _json

    import pandas as pd
    import envelope as E_
    import statemachine as M
    rid = key[0]
    st = _json.loads(state.get[0]) if state.exists else M.new_state(rid)
    seq0 = st["seq"]
    rows = pd.concat(list(pdfs)).sort_values(["partition", "offset"])
    out = []
    for v in rows["value"]:
        try:
            ev = _json.loads(v)
        except ValueError:
            ev = None
        problems = E_.check(ev) if ev is not None else ["not JSON"]
        if problems:
            out.append((E_.TOPIC_DLQ, rid, _json.dumps({"invalid_event": v[:2000], "problems": problems[:10]})))
            continue
        st, o = M.step(st, ev)
        out += [(tp, k, E_.dumps(e) if "event_id" in e else _json.dumps(e)) for tp, k, e in o]
    if st["seq"] != seq0:
        out.append((E_.TOPIC_STATE, rid, _json.dumps(M.state_record(st))))
    if st["state"] == "NEW" and st["seq"] == 0:
        if state.exists:
            state.remove()
    else:
        state.update((_json.dumps(st),))
    yield pd.DataFrame(out, columns=["topic", "key", "value"])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--trigger", default="1 second")
    args = ap.parse_args()
    bs = bootstrap()
    spark = spark_session("neurostream-orchestrator")
    for f in ("envelope.py", "statemachine.py"):
        spark.sparkContext.addPyFile(os.path.join(HERE, f))

    src = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", bs).option("subscribe", E.TOPIC_EVENTS)
           .option("startingOffsets", "earliest").option("failOnDataLoss", "false").load()
           .select(F.col("value").cast("string").alias("value"), "partition", "offset")
           .withColumn("request_id", F.get_json_object("value", "$.request_id")))

    trig = {"availableNow": True} if args.once else {"processingTime": args.trigger}
    out = (src.filter(F.col("request_id").isNotNull())
           .groupBy("request_id")
           .applyInPandasWithState(lifecycle, OUT_SCHEMA, STATE_SCHEMA, "append", GroupStateTimeout.NoTimeout))
    q1 = (out.writeStream.format("kafka").option("kafka.bootstrap.servers", bs)
          .option("checkpointLocation", f"{LAKE}/_checkpoints/orchestrator").trigger(**trig).start())
    bad = (src.filter(F.col("request_id").isNull())
           .select(F.lit("unreadable").alias("key"),
                   F.to_json(F.struct(F.substring("value", 1, 2000).alias("invalid_event"),
                                      F.array(F.lit("no request_id")).alias("problems"))).alias("value")))
    q2 = (bad.writeStream.format("kafka").option("kafka.bootstrap.servers", bs).option("topic", E.TOPIC_DLQ)
          .option("checkpointLocation", f"{LAKE}/_checkpoints/orchestrator_unreadable").trigger(**trig).start())
    print("orchestrator running", flush=True)
    if args.once:
        q1.awaitTermination(); q2.awaitTermination()
    else:
        spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
