"""Record one run of the event-driven pipeline for the demo site, with the real model and every kind of fault.

Same services as events/failure_tests.py (fresh broker + lake, validator, orchestrator, lake writer, retry
relay), two MindLLM workers on the GPU, then:
    300 uploads at 4/s from all 8 subjects, ~3% malformed, ~3% pointing at a missing scan, ~3% re-sent
    gpu-b fails every 9th batch after generating          -> DraftFailed, retry through draft.retry.5s
    subject 1's scan file is away for 15 s at t = 30 s     -> retryable scan_file_missing, backoff recovers
    forged / broken events injected at t = 45 s            -> TransitionRejected + study.dlq
  with --review:
    15% of drafts audit-sampled, gpu-b's every 40th draft comes out empty -> NEEDS_REVIEW
    a simulated reviewer (events/review.py bot, checks against the answer key) approves, edits, rejects,
    requeues; afterwards `review.py learn` -> OUT/learn.json and the feedback set
When the accounting gate has seen every study finish, every message on every topic is snapshotted from the
broker (topic, partition, offset, key, timestamp, value) into OUT/kafka_messages.jsonl, and the run's Delta
tables are copied to OUT/lake. events/export_workflow.py turns that into the site's data.

    python events/record_demo.py [--dry-run 0.3] [--out demo/recorded_events]
"""
import argparse
import json
import os
import shutil
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(os.path.dirname(HERE), "pipeline")]
import failure_tests as FT  # noqa: E402
from common import ROOT  # noqa: E402

COUNT, RATE = 300, 4


def snapshot(out):
    """Every message on every topic, read once from offset 0 (the broker is still up)."""
    from confluent_kafka import Consumer, TopicPartition
    import envelope as E
    from common import bootstrap
    c = Consumer({"bootstrap.servers": bootstrap(), "group.id": "demo-snapshot", "enable.auto.commit": False})
    topics = ["uploads", E.TOPIC_EVENTS, E.TOPIC_JOBS, "draft.retry.5s", "draft.retry.30s", E.TOPIC_STATE, E.TOPIC_DLQ]
    meta = c.list_topics(timeout=20).topics
    tps, ends = [], {}
    for t in topics:
        for p in meta[t].partitions:
            lo, hi = c.get_watermark_offsets(TopicPartition(t, p), timeout=20)
            ends[f"{t}/{p}"] = {"low": lo, "high": hi}
            if hi > lo:
                tps.append(TopicPartition(t, p, lo))
    c.assign(tps)
    want = sum(ends[f"{tp.topic}/{tp.partition}"]["high"] - tp.offset for tp in tps)
    n, idle = 0, 0
    with open(f"{out}/kafka_messages.jsonl", "w") as f:
        while n < want and idle < 20:
            ms = c.consume(num_messages=1000, timeout=1.0)
            idle = 0 if ms else idle + 1
            for m in ms:
                if m.error():
                    continue
                f.write(json.dumps({"topic": m.topic(), "partition": m.partition(), "offset": m.offset(),
                                    "key": (m.key() or b"").decode("utf-8", "replace"), "ts": m.timestamp()[1] / 1000,
                                    "value": (m.value() or b"").decode("utf-8", "replace")}) + "\n")
                n += 1
    groups = {}
    for g in ("workers", "retry-relay"):
        try:
            gc = Consumer({"bootstrap.servers": bootstrap(), "group.id": g, "enable.auto.commit": False})
            parts = [TopicPartition(t, p) for t in (E.TOPIC_JOBS, "draft.retry.5s", "draft.retry.30s") for p in meta[t].partitions]
            groups[g] = {f"{tp.topic}/{tp.partition}": tp.offset for tp in gc.committed(parts, timeout=20) if tp.offset >= 0}
            gc.close()
        except Exception as e:  # noqa: BLE001
            groups[g] = {"error": str(e)}
    c.close()
    json.dump({"end_offsets": ends, "committed": groups, "messages": n, "expected": want}, open(f"{out}/kafka_offsets.json", "w"), indent=1)
    return n, want


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", type=float, default=None, help="CPU placeholder model (plumbing check)")
    ap.add_argument("--out", default=f"{ROOT}/demo/recorded_events")
    ap.add_argument("--review", action="store_true", help="human-review workflow with a simulated reviewer")
    args = ap.parse_args()
    FT.F0.restore_scan()
    r = FT.Run("demo_record")
    print("run dir", r.dir, flush=True)
    gen = ["--dry-run", str(args.dry_run)] if args.dry_run is not None else []
    if args.review:
        os.environ["NS_REVIEW_SAMPLE_PCT"] = "15"  # the orchestrator reads it when it starts
    try:
        r.fresh_infra(); r.services()
        r.start("gpu-a", [FT.PY_GEN, "events/worker.py", "--worker-id", "gpu-a", "--batch-size", "8", "--poll-size", "32", *gen])
        r.start("gpu-b", [FT.PY_GEN, "events/worker.py", "--worker-id", "gpu-b", "--batch-size", "8", "--poll-size", "32",
                          "--fail-every", "9", *(["--blank-every", "40"] if args.review else []), *gen])
        for w in ("gpu-a", "gpu-b"):
            print(w, "ready after", round(r.wait_log(w, '"event": "ready"', timeout=900), 1), "s", flush=True)
        time.sleep(5)
        t0 = time.time()
        r.start("replay", [FT.PY_GEN, "pipeline/replay.py", "--topic", "uploads", "--count", str(COUNT), "--rate", str(RATE),
                           "--bad-format", "0.03", "--missing-scan", "0.03", "--duplicate", "0.03", "--seed", "42",
                           "--run-id", "demo", "--log", f"{r.dir}/replay.jsonl"])
        if args.review:
            r.start("reviewer", [FT.PY_SPARK, "events/review.py", "bot", "--idle", "120", "--delay", "1"])
        time.sleep(max(0, t0 + 30 - time.time()))
        try:
            os.rename(FT.F0.SCAN, FT.F0.SCAN_AWAY); gone = time.time() - t0
            time.sleep(15)
        finally:
            FT.F0.restore_scan()
        back = time.time() - t0
        time.sleep(max(0, t0 + 45 - time.time()))
        forged = json.loads(subprocess.run([FT.PY_GEN, "events/inject.py"], cwd=ROOT, capture_output=True, text=True, check=True).stdout)
        r.procs["replay"].wait()
        if args.review:
            r.procs["reviewer"].wait()
        acc = r.accounting(wait=300)
        if args.review:
            subprocess.run([FT.PY_SPARK, "events/review.py", "learn", "--min-n", "5"], cwd=ROOT, env=dict(os.environ, NS_LAKE=FT.LAKE),
                           stdout=open(f"{r.dir}/learn.json", "w"), stderr=subprocess.STDOUT)
        print(json.dumps({k: acc.get(k) for k in FT.KEEP}, default=str), flush=True)
        time.sleep(10)  # let the lake writer and study.state settle before the snapshot
        os.makedirs(args.out, exist_ok=True)
        n, want = snapshot(args.out)
        print("snapshot", n, "of", want, "messages", flush=True)
    finally:
        FT.F0.restore_scan()
        r.stop_all()
    shutil.rmtree(f"{args.out}/lake", ignore_errors=True)
    shutil.copytree(FT.LAKE, f"{args.out}/lake", ignore=shutil.ignore_patterns("_checkpoints"))
    for f in os.listdir(r.dir):
        if f.endswith((".log", ".jsonl", ".json")):
            shutil.copy(f"{r.dir}/{f}", args.out)
    json.dump({"t0": t0, "scan_away": [round(gone, 1), round(back, 1)], "forged": forged,
               "model": "dry-run" if gen else "mindllm", "count": COUNT, "rate": RATE,
               "review": {"sample_pct": 15, "blank_every": 40, "reviewer": "sim-reviewer"} if args.review else None},
              open(f"{args.out}/faults.json", "w"), indent=1)
    print("recorded to", args.out, flush=True)


if __name__ == "__main__":
    main()
