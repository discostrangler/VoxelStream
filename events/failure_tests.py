"""Reliability experiments for the event-driven pipeline, CPU only, dry-run workers.

Seven scenarios:
    worker_kill            kill -9 one of two workers mid-stream
    crash_after_publish    a worker publishes DraftGenerated, then dies before committing the job
    scan_removed           subject 1's scan file disappears for 15 s (retryable: backoff should recover most)
    validator_restart      the Spark validator is killed and restarted (re-emits events it already wrote)
    orchestrator_restart   the Spark orchestrator is killed and restarted (state comes back from its checkpoint)
    illegal_events         forged / broken events injected into study.events while traffic flows
    review                 human review: 15% audit sample + empty drafts (a broken worker) go to NEEDS_REVIEW; a
                           scan outage long enough to exhaust retries kills studies; a simulated reviewer
                           (events/review.py bot) approves, edits, rejects and requeues, incl. redriving the dead
Each run: fresh broker + lake, all services, 300 requests at 6/s with a few faulty uploads, then
events/accounting.py. Results in runs/events_<name>_<time>/result.json.

    python events/failure_tests.py [scenario ...]
"""
import json
import os
import shutil
import signal
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(os.path.dirname(HERE), "pipeline")]
from common import ROOT, SCANS  # noqa: E402

PY_SPARK = os.environ.get("PY_SPARK", "python")
PY_GEN = os.environ.get("PY_GEN", "python")
LAKE = os.environ.setdefault("NS_LAKE", f"{ROOT}/lake_events")
DRAFT_S, RATE, COUNT = 0.2, 6, 300
SCAN = f"{SCANS}/subject_1/test.npy"
SCAN_AWAY = SCAN + ".removed-by-failure-test"


def sh(cmd):
    return subprocess.run(cmd, shell=True, check=True, capture_output=True, text=True).stdout


def restore_scan():
    if os.path.exists(SCAN_AWAY) and not os.path.exists(SCAN):
        os.rename(SCAN_AWAY, SCAN)


class Run:
    def __init__(self, name):
        self.name = name
        self.dir = f"{ROOT}/runs/events_{name}_{time.strftime('%Y%m%d_%H%M%S')}"
        os.makedirs(self.dir)
        self.procs = {}

    def start(self, name, cmd, env=None):
        log = open(f"{self.dir}/{name}.log", "w")
        self.procs[name] = subprocess.Popen(cmd, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT,
                                            start_new_session=True, env={**os.environ, **env} if env else None)
        return self.procs[name]

    def kill(self, name, sig=signal.SIGKILL):
        p = self.procs[name]
        os.killpg(p.pid, sig)  # whole group: the Spark JVM dies with its Python driver
        p.wait()

    def wait_log(self, name, text, timeout=300):
        t = time.time()
        while time.time() - t < timeout:
            if text in open(f"{self.dir}/{name}.log").read():
                return time.time() - t
            time.sleep(1)
        raise TimeoutError(f"{name}: '{text}' not seen in {timeout}s")

    def fresh_infra(self):
        sh(f"{ROOT}/kafka/stop_kafka.sh")
        shutil.rmtree(f"{ROOT}/kafka/data", ignore_errors=True)
        shutil.rmtree(LAKE, ignore_errors=True)
        sh(f"{ROOT}/kafka/start_kafka.sh")
        sh(f"{HERE}/create_topics.sh")

    def service(self, name):
        script = {"validator": "validator.py", "orchestrator": "orchestrator.py", "lake_writer": "lake_writer.py"}[name]
        self.start(name, [PY_SPARK, f"events/{script}"])

    def services(self):
        for n in ("validator", "orchestrator", "lake_writer"):
            self.service(n)
        self.start("relay", [PY_GEN, "events/retry_relay.py"])
        for n, word in (("validator", "ev_validator running"), ("orchestrator", "orchestrator running"),
                        ("lake_writer", "lake_writer running"), ("relay", "retry_relay running")):
            self.wait_log(n, word)
        time.sleep(5)

    def worker(self, wid, *extra):
        return self.start(wid, [PY_GEN, "events/worker.py", "--worker-id", wid, "--dry-run", str(DRAFT_S), *extra])

    def replay(self):
        return self.start("replay", [PY_GEN, "pipeline/replay.py", "--topic", "uploads", "--count", str(COUNT),
                                     "--rate", str(RATE), "--subjects", "1", "2", "--bad-format", "0.02",
                                     "--missing-scan", "0.02", "--duplicate", "0.03", "--log", f"{self.dir}/replay.jsonl"])

    def accounting(self, wait=180):
        out = f"{self.dir}/accounting.json"
        subprocess.run([PY_SPARK, "events/accounting.py", "--log", f"{self.dir}/replay.jsonl", "--wait", str(wait),
                        "--out", out], cwd=ROOT, capture_output=True, env=dict(os.environ, NS_LAKE=LAKE))
        return json.load(open(out))

    def stop_all(self):
        for name, p in self.procs.items():
            if p.poll() is None:
                os.killpg(p.pid, signal.SIGTERM)
        for p in self.procs.values():
            try:
                p.wait(30)
            except subprocess.TimeoutExpired:
                os.killpg(p.pid, signal.SIGKILL)
        sh(f"{ROOT}/kafka/stop_kafka.sh")


def restart(r, name, at=15, down=10):
    time.sleep(at)
    r.kill(name)
    t = time.time()
    time.sleep(down)
    r.service(name)
    r.wait_log(name, {"validator": "ev_validator running"}.get(name, f"{name} running"))
    return round(time.time() - t, 1)


def sc_worker_kill(r):
    r.worker("gen0"); r.worker("gen1"); r.replay()
    time.sleep(20); r.kill("gen1")
    r.procs["replay"].wait()
    return r.accounting(), {"killed_at_s": 20}


def sc_crash_after_publish(r):
    r.worker("gen0"); r.worker("gen1", "--crash-after-publish", "30"); r.replay()
    r.procs["replay"].wait()
    crash = [json.loads(l) for l in open(f"{r.dir}/gen1.log") if "injected_crash" in l]
    return r.accounting(), {"crash_logged": bool(crash)}


def sc_scan_removed(r):
    r.worker("gen0"); r.worker("gen1"); r.replay()
    try:
        time.sleep(15); os.rename(SCAN, SCAN_AWAY); gone = time.time(); time.sleep(15)
    finally:
        restore_scan()
    back = time.time()
    r.procs["replay"].wait()
    return r.accounting(), {"scan_removed_for_s": round(back - gone, 1), "file_restored": os.path.exists(SCAN)}


def sc_validator_restart(r):
    r.worker("gen0"); r.worker("gen1"); r.replay()
    down = restart(r, "validator")
    r.procs["replay"].wait()
    return r.accounting(), {"validator_down_s": down}


def sc_orchestrator_restart(r):
    r.worker("gen0"); r.worker("gen1"); r.replay()
    down = restart(r, "orchestrator")
    r.procs["replay"].wait()
    return r.accounting(), {"orchestrator_down_s": down}


def sc_illegal_events(r):
    r.worker("gen0"); r.worker("gen1"); r.replay()
    time.sleep(15)
    forged = json.loads(subprocess.run([PY_GEN, "events/inject.py"], cwd=ROOT, capture_output=True, text=True, check=True).stdout)
    r.procs["replay"].wait()
    acc = r.accounting()
    rejected = acc.get("transition_rejected", {})
    ok = rejected.get("unknown_study", 0) >= 1 and rejected.get("validated_before_upload", 0) >= 1 and acc.get("dlq_rows", 0) >= 4
    return acc, {"forged": forged, "forged_events_refused": ok}


def sc_review(r):
    r.worker("gen0"); r.worker("gen1", "--blank-every", "25"); r.replay()
    try:  # 50 s outage: attempt 0, the 5 s retry and the 30 s retry all miss the file -> dead, too_many_retries
        time.sleep(10); os.rename(SCAN, SCAN_AWAY); gone = time.time(); time.sleep(50)
    finally:
        restore_scan()
    back = time.time()
    r.start("reviewer", [PY_SPARK, "events/review.py", "bot", "--idle", "45", "--delay", "0.5"])
    r.procs["replay"].wait()
    r.procs["reviewer"].wait()
    acc = r.accounting()
    subprocess.run([PY_SPARK, "events/review.py", "learn", "--min-n", "5"], cwd=ROOT, env=dict(os.environ, NS_LAKE=LAKE),
                   stdout=open(f"{r.dir}/learn.json", "w"), stderr=subprocess.STDOUT)
    rv = acc.get("review", {})
    d = rv.get("decisions", {})
    checks = {"flagged": rv.get("requested", 0) > 0, "all_decided": "review_pending" not in acc.get("outcomes", {}),
              "approved": d.get("ReviewApproved", 0) > 0, "edited": d.get("ReviewEdited", 0) > 0,
              "rejected": d.get("ReviewRejected", 0) > 0, "requeued": d.get("StudyRequeued", 0) > 0,
              "redriven_completed": rv.get("requeued_then_completed", 0) > 0,
              "empty_drafts_flagged": rv.get("flags", {}).get("empty_draft", 0) > 0}
    return acc, {"scan_removed_for_s": round(back - gone, 1), "review_checks": checks, "review_ok": all(checks.values())}


SCENARIOS = {"worker_kill": sc_worker_kill, "crash_after_publish": sc_crash_after_publish, "scan_removed": sc_scan_removed,
             "validator_restart": sc_validator_restart, "orchestrator_restart": sc_orchestrator_restart,
             "illegal_events": sc_illegal_events, "review": sc_review}
ENV = {"review": {"NS_REVIEW_SAMPLE_PCT": "15"}}  # set before the services start (the orchestrator reads it once)
KEEP = ["sent_by_kind", "outcomes", "report_rows", "duplicate_report_rows", "wasted_gpu_generations", "draft_skipped_events",
        "draft_failed_events", "retries_scheduled", "completed_after_retry", "benign_repeats", "transition_rejected",
        "dlq_rows", "broken_causation_links", "studies_split_across_partitions", "foreign_report_rows", "parked_drafts", "review", "latency_s", "PASS"]


def main():
    restore_scan()
    names = sys.argv[1:] or list(SCENARIOS)
    results = {}
    for name in names:
        r = Run(name)
        print(f"== {name}  ({r.dir})", flush=True)
        saved = {k: os.environ.get(k) for k in ENV.get(name, {})}
        os.environ.update(ENV.get(name, {}))
        try:
            r.fresh_infra(); r.services()
            acc, extra = SCENARIOS[name](r)
            results[name] = {**{k: acc.get(k) for k in KEEP}, **extra}
            if name == "illegal_events":
                results[name]["PASS"] = bool(acc.get("PASS") and extra["forged_events_refused"])
            if name == "review":
                results[name]["PASS"] = bool(acc.get("PASS") and extra["review_ok"])
        except Exception as e:  # noqa: BLE001
            results[name] = {"PASS": False, "error": f"{type(e).__name__}: {e}"}
        finally:
            for k, v in saved.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v
            restore_scan()
            r.stop_all()
            if os.path.isdir(LAKE):  # keep this run's tables: the next scenario wipes the shared lake
                shutil.copytree(LAKE, f"{r.dir}/lake", ignore=shutil.ignore_patterns("_checkpoints"))
        print(json.dumps(results[name], indent=2, default=str), flush=True)
        json.dump(results[name], open(f"{r.dir}/result.json", "w"), indent=2, default=str)
    print("SUMMARY", json.dumps({k: v.get("PASS") for k, v in results.items()}), flush=True)


if __name__ == "__main__":
    main()
