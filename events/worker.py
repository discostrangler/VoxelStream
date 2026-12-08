"""GPU worker (event-driven): consume DraftRequested jobs, emit what happened as events.

Per job:
  0. idempotency: look the study up in a local copy of the compacted `study.state` topic; if a draft
     already exists (GENERATED / COMPLETED), the study is dead, or a later attempt is under way, emit
     DraftSkipped and do no GPU work
  1. fetch the scan and verify its checksum; failure -> DraftFailed (scan_file_missing is retryable,
     a missing manifest entry or a checksum mismatch is permanent)
  2. DraftStarted, generate, then DraftGenerated or DraftFailed (generation errors are retryable)
  3. flush, and only then commit the job offset (at-least-once; duplicates are caught by step 0 and
     by the orchestrator)
The worker never decides about retries: it reports, the orchestrator schedules the next attempt.

    python events/worker.py --worker-id gpu-a [--dry-run 0.3] [--fail-every 9]
"""
import argparse
import json
import os
import signal
import socket
import sys
import threading
import time
import uuid

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(os.path.dirname(HERE), "pipeline")]
import envelope as E  # noqa: E402
from batch_window import collect_subject_batch  # noqa: E402
from common import MODEL_VERSION, PRODUCER_CONF, bootstrap  # noqa: E402
from generator import ScanStore, make_model, subject_batches  # noqa: E402

STOP = False
DONE_STATES = {"GENERATED", "COMPLETED", "DEAD"}


def _stop(*_):
    global STOP
    STOP = True


class StateCache(threading.Thread):
    """Local, continuously updated copy of the compacted study.state topic (request_id -> latest state)."""

    def __init__(self, bs):
        super().__init__(daemon=True)
        self.c = Consumer({"bootstrap.servers": bs, "group.id": f"state-cache-{uuid.uuid4().hex[:8]}",
                           "enable.auto.commit": False, "auto.offset.reset": "earliest"})
        md = self.c.list_topics(E.TOPIC_STATE, timeout=20).topics[E.TOPIC_STATE]
        self.c.assign([TopicPartition(E.TOPIC_STATE, p, 0) for p in md.partitions])
        self.states, self.lock = {}, threading.Lock()

    def run(self):
        while not STOP:
            for m in self.c.consume(num_messages=500, timeout=0.5):
                if m.error() is None:
                    s = json.loads(m.value())
                    with self.lock:
                        old = self.states.get(s["request_id"])
                        if old is None or s["seq"] >= old["seq"]:
                            self.states[s["request_id"]] = s
        self.c.close()

    def get(self, rid):
        with self.lock:
            return self.states.get(rid)


def classify(exc):
    msg = str(exc)
    if isinstance(exc, LookupError):
        return msg, msg not in E.PERMANENT
    if "out of memory" in msg.lower():
        return "cuda_oom", True
    return "generation_error", True


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--worker-id", default=f"{socket.gethostname()}-{os.getpid()}")
    ap.add_argument("--group", default="workers")
    ap.add_argument("--batch-size", type=int, default=1)
    ap.add_argument("--poll-size", type=int, default=0,
                    help="jobs pulled per round (default: --batch-size); larger lets GPU batches fill per subject")
    ap.add_argument("--batch-wait", type=float, default=0.05, metavar="SECONDS",
                    help="Kafka poll timeout, or initial idle poll timeout with --coalesce-ms")
    ap.add_argument("--coalesce-ms", type=int, metavar="MS",
                    help="enable subject-aware batching and wait up to MS after the first message (0 drains only ready jobs)")
    ap.add_argument("--subjects", type=int, nargs="+", default=list(range(1, 9)))
    ap.add_argument("--dry-run", type=float, default=None, metavar="SECONDS")
    ap.add_argument("--fail-every", type=int, default=0)
    ap.add_argument("--session-timeout-ms", type=int, default=10000)
    ap.add_argument("--crash-after-publish", type=int, default=0, metavar="N")
    ap.add_argument("--no-idempotency", action="store_true", help="ablation: skip the study.state check")
    args = ap.parse_args()
    if args.batch_size < 1 or args.poll_size < 0:
        ap.error("--batch-size must be positive and --poll-size must be nonnegative")
    if args.coalesce_ms is not None and args.coalesce_ms < 0:
        ap.error("--coalesce-ms must be nonnegative")
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    bs, me, nonce = bootstrap(), args.worker_id, uuid.uuid4().hex[:6]
    store = ScanStore()
    t = time.time()
    model = make_model(args.dry_run, args.fail_every, args.subjects)
    cache = StateCache(bs)
    cache.start()
    print(json.dumps({"event": "ready", "worker": me, "gpu": model.gpu, "load_seconds": round(time.time() - t, 1)}), flush=True)

    producer = Producer({**PRODUCER_CONF, "bootstrap.servers": bs, "enable.idempotence": True, "acks": "all", "linger.ms": 2})
    consumer = Consumer({"bootstrap.servers": bs, "group.id": args.group, "enable.auto.commit": False,
                         "auto.offset.reset": "earliest", "max.poll.interval.ms": 900000,
                         "session.timeout.ms": args.session_timeout_ms,
                         "heartbeat.interval.ms": max(1000, args.session_timeout_ms // 3)})
    consumer.subscribe([E.TOPIC_JOBS])

    def emit(type_, job, payload, cause, tag):
        ev = E.make(type_, job["request_id"], payload, attempt=job["attempt"], causation_id=cause, producer=me,
                    extra=f"{me}|{nonce}|{tag}")
        producer.produce(E.TOPIC_EVENTS, key=job["request_id"], value=E.dumps(ev))
        return ev

    stats = {"served": 0, "skipped": 0, "failed": 0, "generated": 0}
    batches = 0

    def poll(size, timeout):
        return [m for m in consumer.consume(num_messages=size, timeout=timeout)
                if m.error() is None or m.error().code() != KafkaError._PARTITION_EOF]

    def prepare(m):
        if m.error():
            return None
        tag = f"{m.partition()}/{m.offset()}"
        try:
            job = json.loads(m.value())
        except ValueError:
            job = None
        if job is None or E.check(job) or job.get("type") != "DraftRequested":
            producer.produce(E.TOPIC_DLQ, key="bad-job", value=json.dumps({"invalid_job": m.value().decode("utf-8", "replace")[:2000], "worker": me}))
            return None
        s = None if args.no_idempotency else cache.get(job["request_id"])
        if s and (s["state"] in DONE_STATES or s["attempt"] > job["attempt"]):
            emit("DraftSkipped", job, {"worker": me, "reason": "already_" + s["state"].lower() if s["state"] in DONE_STATES
                                       else "superseded_attempt", "seen_state": s["state"]}, job["event_id"], tag)
            stats["skipped"] += 1
            return None
        p = job["payload"]
        try:
            return job, tag, store.get(p["subject"], p["split"], p["sample"])
        except LookupError as e:
            cls, retryable = classify(e)
            emit("DraftFailed", job, {"worker": me, "error_class": cls, "retryable": retryable, "error": cls},
                 job["event_id"], tag)
            stats["failed"] += 1
            return None

    poll_size = args.poll_size or args.batch_size
    while not STOP:
        if args.coalesce_ms is None:
            msgs = poll(poll_size, args.batch_wait)
            received = len(msgs)
            work = [item for m in msgs if (item := prepare(m)) is not None]
        else:
            received, work = collect_subject_batch(poll, prepare, poll_size=poll_size, batch_size=args.batch_size,
                                                   wait_s=args.coalesce_ms / 1000, idle_wait_s=args.batch_wait)
        if not received:
            continue
        if work:
            reqs = [(dict(j["payload"], request_id=j["request_id"]), v) for j, _, v in work]
            sizes = [0] * len(reqs)
            for indices in subject_batches(reqs, args.batch_size):
                for i in indices:
                    sizes[i] = len(indices)
            started = [emit("DraftStarted", j, {"worker": me, "gpu": model.gpu, "batch_size": sizes[i]},
                            j["event_id"], tag)["event_id"] for i, (j, tag, _) in enumerate(work)]
            producer.poll(0)
            t0 = time.time()
            try:
                drafts, err = model.generate(reqs, max_batch=args.batch_size), None
            except Exception as e:  # noqa: BLE001 - every model failure is reported, the orchestrator decides
                drafts, err = None, e
                if "out of memory" in str(e).lower() and hasattr(model, "torch"):
                    model.torch.cuda.empty_cache()
            dt = time.time() - t0
            for i, (j, tag, _) in enumerate(work):
                if err is None:
                    emit("DraftGenerated", j, {"worker": me, "gpu": model.gpu, "draft": drafts[i], "gpu_seconds": dt / len(work),
                                               "batch_size": sizes[i], "started_ts": t0,
                                               **{k: j["payload"][k] for k in E.STUDY}, "model_version": MODEL_VERSION},
                         started[i], tag)
                    stats["generated"] += 1
                else:
                    cls, retryable = classify(err)
                    emit("DraftFailed", j, {"worker": me, "error_class": cls, "retryable": retryable,
                                            "error": f"{type(err).__name__}: {err}"[:300]}, started[i], tag)
                    stats["failed"] += 1
        if producer.flush(60) != 0:
            print(json.dumps({"event": "flush_timeout_exit", "worker": me}), flush=True)
            consumer.close()
            sys.exit(2)
        batches += 1
        if args.crash_after_publish and batches == args.crash_after_publish:
            print(json.dumps({"event": "injected_crash_after_publish", "worker": me, "uncommitted": received, "ts": time.time()}), flush=True)
            os._exit(9)
        consumer.commit(asynchronous=False)
        stats["served"] += received
    consumer.close()
    print(json.dumps({"event": "stopped", "worker": me, **stats}), flush=True)


if __name__ == "__main__":
    main()
