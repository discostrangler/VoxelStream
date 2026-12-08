"""Snapshot the Kafka cluster that holds the recorded demo run -> demo/site/data/kafka.json.

Reads, never writes: topic/partition metadata, watermarks, configs, consumer groups with their
committed offsets (lag), and every message (assign() + no commit, so no group state changes).
Run with the broker up (kafka/start_kafka.sh) in the mindllm env.
"""
import json
import os
import sys
import time

from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import AdminClient, ConfigResource

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "pipeline"))
from common import bootstrap  # noqa: E402

OUT = os.environ.get("OUT", os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "demo", "site", "data")) + "/kafka.json"
TOPICS = ["requests", "validated", "results", "dead-letter"]
KEEP_CONF = ["cleanup.policy", "retention.ms", "segment.bytes", "max.message.bytes", "min.insync.replicas",
             "compression.type", "message.timestamp.type"]
BROKER_CONF = ["num.partitions", "log.retention.hours", "num.network.threads", "num.io.threads",
               "offsets.topic.replication.factor", "process.roles", "log.segment.bytes"]

bs = bootstrap()
admin = AdminClient({"bootstrap.servers": bs})
md = admin.list_topics(timeout=20)
cluster = {"bootstrap": "single node, KRaft (no ZooKeeper)", "cluster_id": md.cluster_id,
           "controller_id": md.controller_id, "brokers": [{"id": b.id} for b in md.brokers.values()],
           "kafka_version": "4.1.0"}

bres = admin.describe_configs([ConfigResource("BROKER", str(md.controller_id))])
for _, f in bres.items():
    c = f.result()
    cluster["config"] = {k: c[k].value for k in BROKER_CONF if k in c}

cons = Consumer({"bootstrap.servers": bs, "group.id": "neurostream-snapshot-readonly",
                 "enable.auto.commit": False, "enable.partition.eof": True, "auto.offset.reset": "earliest"})
topics, messages = [], []
cres = admin.describe_configs([ConfigResource("TOPIC", t) for t in TOPICS])
tconf = {r.name: {k: v.value for k, v in f.result().items() if k in KEEP_CONF} for r, f in cres.items()}
for t in TOPICS:
    parts = []
    for p in sorted(md.topics[t].partitions):
        pm = md.topics[t].partitions[p]
        lo, hi = cons.get_watermark_offsets(TopicPartition(t, p), timeout=10)
        parts.append({"partition": p, "leader": pm.leader, "replicas": list(pm.replicas), "isr": list(pm.isrs),
                      "start": lo, "end": hi})
    topics.append({"name": t, "partitions": parts, "config": tconf.get(t, {})})
    # read every message of the topic once
    tps = [TopicPartition(t, p["partition"], p["start"]) for p in parts if p["end"] > p["start"]]
    left = {tp.partition for tp in tps}
    cons.assign(tps)
    deadline = time.time() + 60
    while left and time.time() < deadline:
        m = cons.poll(1.0)
        if m is None:
            continue
        if m.error():
            if m.error().code() == -191:  # _PARTITION_EOF
                left.discard(m.partition())
            continue
        try:
            val = json.loads(m.value())
        except Exception:
            val = m.value().decode("utf-8", "replace")
        messages.append({"topic": t, "partition": m.partition(), "offset": m.offset(),
                         "ts": m.timestamp()[1], "key": m.key().decode() if m.key() else None,
                         "bytes": len(m.value() or b""),
                         "headers": {k: (v.decode() if v else None) for k, v in (m.headers() or [])},
                         "value": val})
    cons.unassign()
cons.close()

groups = []
for g in admin.list_consumer_groups().result(timeout=20).valid:
    if g.group_id == "neurostream-snapshot-readonly":
        continue
    d = admin.describe_consumer_groups([g.group_id])[g.group_id].result()
    off = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(g.group_id)])[g.group_id].result()
    committed = [{"topic": tp.topic, "partition": tp.partition, "offset": tp.offset} for tp in off.topic_partitions]
    groups.append({"group": g.group_id, "state": str(d.state).split(".")[-1], "type": str(getattr(d, "type", "")),
                   "members": len(d.members), "committed": committed})
# the snapshot reader never committed, but drop its group if the broker kept it
try:
    admin.delete_consumer_groups(["neurostream-snapshot-readonly"])["neurostream-snapshot-readonly"].result()
except Exception:
    pass

messages.sort(key=lambda m: (m["ts"], m["topic"], m["partition"], m["offset"]))
json.dump({"snapshot_at": int(time.time() * 1000), "cluster": cluster, "topics": topics,
           "groups": groups, "messages": messages}, open(OUT, "w"), separators=(",", ":"))
print("topics", [(t["name"], sum(p["end"] for p in t["partitions"])) for t in topics])
print("groups", [(g["group"], g["state"], len(g["committed"])) for g in groups])
print("messages", len(messages))
