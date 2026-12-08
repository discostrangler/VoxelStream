"""Delayed-retry relay: holds DraftRequested jobs on draft.retry.* until payload.not_before, then moves
them to draft.jobs. A partition whose head message is not due yet is paused (the message is re-read
when due), so one waiting retry never blocks the others in other partitions and nothing is busy-waited.
Offsets are committed only after the job is safely on draft.jobs.

    python events/retry_relay.py
"""
import json
import os
import signal
import sys
import time

from confluent_kafka import Consumer, Producer, TopicPartition

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(os.path.dirname(HERE), "pipeline")]
import envelope as E  # noqa: E402
from common import PRODUCER_CONF, bootstrap  # noqa: E402

STOP = False


def _stop(*_):
    global STOP
    STOP = True


def main():
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    bs = bootstrap()
    c = Consumer({"bootstrap.servers": bs, "group.id": "retry-relay", "enable.auto.commit": False,
                  "auto.offset.reset": "earliest"})
    p = Producer({**PRODUCER_CONF, "bootstrap.servers": bs, "enable.idempotence": True, "acks": "all"})
    c.subscribe(list(E.RETRY_TOPICS.values()))
    paused = {}  # (topic, partition) -> (due_ts, offset)
    moved = 0
    print("retry_relay running", flush=True)
    while not STOP:
        now = time.time()
        for (t, part), (due, off) in list(paused.items()):
            if due <= now:
                tp = TopicPartition(t, part, off)
                c.resume([tp]); c.seek(tp)
                del paused[(t, part)]
        m = c.poll(0.5)
        if m is None or m.error():
            continue
        try:
            job = json.loads(m.value())
            due = float(job["payload"].get("not_before") or 0)
        except (ValueError, KeyError, TypeError):
            p.produce(E.TOPIC_DLQ, key="bad-retry", value=json.dumps({"invalid_retry": m.value().decode("utf-8", "replace")[:2000]}))
            p.flush(30); c.commit(m, asynchronous=False)
            continue
        if due > time.time():
            tp = TopicPartition(m.topic(), m.partition(), m.offset())
            c.pause([tp]); paused[(m.topic(), m.partition())] = (due, m.offset())
            continue
        p.produce(E.TOPIC_JOBS, key=job["request_id"], value=m.value())
        if p.flush(30) != 0:
            sys.exit(2)          # not committed -> relayed again after restart (duplicate job, caught downstream)
        c.commit(m, asynchronous=False)
        moved += 1
    c.close()
    print(json.dumps({"event": "stopped", "moved": moved}), flush=True)


if __name__ == "__main__":
    main()
