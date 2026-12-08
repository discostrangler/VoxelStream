"""Failure experiments (proposal Table 3, "Failure cases"), run on CPU with dry-run generators.

Each scenario starts from a fresh broker and lake, replays steady traffic through the full
pipeline, injects one fault, then checks that every request ended in a report or a dead-letter
(never silence) and that no report is duplicated.

    worker_kill          kill -9 one of two generators mid-stream; measure how long until the
                         survivor serves the partitions the dead worker owned
    crash_after_publish  a generator publishes results then dies before committing: the same
                         requests are served twice, the reports table must still hold one row each
    scan_removed         a scan file disappears from shared storage for a while: requests for it
                         are dead-lettered with a reason, everything else is unaffected
    spark_restart        the Spark validation job is killed and restarted: it resumes from its
                         checkpoint, nothing is lost or validated twice

    python pipeline/failure_tests.py                    # all scenarios
    python pipeline/failure_tests.py worker_kill        # one
"""
import json
import os
import shutil
import signal
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import LAKE, ROOT, SCANS  # noqa: E402

PY_SPARK = os.environ.get("PY_SPARK", "python")
PY_GEN = os.environ.get("PY_GEN", "python")
DRAFT_S = 0.2          # dry-run seconds per draft -> 2 workers serve ~10 req/s
RATE, COUNT = 6, 300   # ~50 s of traffic, comfortably under capacity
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
        self.dir = f"{ROOT}/runs/failure_{name}_{time.strftime('%Y%m%d_%H%M%S')}"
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
        sh(f"{ROOT}/kafka/create_topics.sh")

    def spark_jobs(self):
        self.start("validate", [PY_SPARK, "pipeline/validate_stream.py"])
        self.start("sink", [PY_SPARK, "pipeline/results_sink.py"])
        self.wait_log("validate", "validate_stream running")
        self.wait_log("sink", "results_sink running")

    def generator(self, wid, *extra):
        return self.start(wid, [PY_GEN, "pipeline/generator.py", "--worker-id", wid,
                                "--dry-run", str(DRAFT_S), *extra])

    def replay(self):
        return self.start("replay", [PY_GEN, "pipeline/replay.py", "--count", str(COUNT), "--rate", str(RATE),
                                     "--subjects", "1", "2", "--log", f"{self.dir}/replay.jsonl"])

    def accounting(self):
        out = f"{self.dir}/accounting.json"
        subprocess.run([PY_SPARK, "pipeline/accounting.py", "--log", f"{self.dir}/replay.jsonl",
                        "--wait", "150", "--out", out], cwd=ROOT, capture_output=True)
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


def reports_df():
    from deltalake import DeltaTable
    return DeltaTable(f"{LAKE}/reports").to_pandas()


def dead_df():
    from deltalake import DeltaTable
    p = f"{LAKE}/dead_letters"
    return DeltaTable(p).to_pandas() if os.path.exists(f"{p}/_delta_log") else None


def scenario_worker_kill(r):
    r.generator("gen0"); r.generator("gen1")
    r.replay()
    time.sleep(20)
    kill_ts = time.time()
    r.kill("gen1")
    r.procs["replay"].wait()
    acc = r.accounting()
    rep = reports_df()
    owned = set(rep[(rep.worker == "gen1")].kafka_partition)          # partitions gen1 was serving
    after = rep[(rep.worker == "gen0") & rep.kafka_partition.isin(owned) & (rep.gen_start_ts > kill_ts)]
    recovery = float(after.gen_start_ts.min() - kill_ts) if len(after) else None
    return acc, {"killed_at_s_into_run": 20, "partitions_of_killed_worker": sorted(int(x) for x in owned),
                 "recovery_seconds": round(recovery, 2) if recovery is not None else None,
                 "served_by_gen1_before_kill": int((rep.worker == "gen1").sum())}


def scenario_crash_after_publish(r):
    r.generator("gen0"); r.generator("gen1", "--crash-after-publish", "30")
    r.replay()
    r.procs["replay"].wait()
    acc = r.accounting()
    crash = [json.loads(l) for l in open(f"{r.dir}/gen1.log") if "injected_crash" in l]
    rep = reports_df()
    return acc, {"crash_logged": bool(crash), "uncommitted_at_crash": crash[0]["uncommitted"] if crash else None,
                 "report_rows_with_n_deliveries_gt_1": int((rep.n_deliveries > 1).sum())}


def scenario_scan_removed(r):
    r.generator("gen0"); r.generator("gen1")
    r.replay()
    try:
        time.sleep(15)
        os.rename(SCAN, SCAN_AWAY); gone = time.time()
        time.sleep(15)
    finally:
        restore_scan()
    back = time.time()
    r.procs["replay"].wait()
    acc = r.accounting()
    d = dead_df()
    missing = d[d.reason == "scan_file_missing"] if d is not None else []
    return acc, {"scan_removed_for_s": round(back - gone, 1),
                 "dead_scan_file_missing": int(len(missing)),
                 "all_of_them_subject_1": bool(len(missing) and (missing.subject == 1).all()),
                 "file_restored": os.path.exists(SCAN) and not os.path.exists(SCAN_AWAY)}


def scenario_spark_restart(r):
    r.generator("gen0"); r.generator("gen1")
    r.replay()
    time.sleep(15)
    r.kill("validate")
    down = time.time()
    time.sleep(10)
    r.start("validate", [PY_SPARK, "pipeline/validate_stream.py"])
    r.wait_log("validate", "validate_stream running")
    down_s = time.time() - down  # killed -> restarted query running again
    r.procs["replay"].wait()
    acc = r.accounting()
    from deltalake import DeltaTable
    reqs = DeltaTable(f"{LAKE}/requests").to_pandas()
    return acc, {"validator_down_s": round(down_s, 1),
                 "requests_table_rows": int(len(reqs)),
                 "requests_validated_twice": int(len(reqs) - reqs.request_id.nunique())}


SCENARIOS = {"worker_kill": scenario_worker_kill, "crash_after_publish": scenario_crash_after_publish,
             "scan_removed": scenario_scan_removed, "spark_restart": scenario_spark_restart}


def main():
    restore_scan()
    names = sys.argv[1:] or list(SCENARIOS)
    results = {}
    for name in names:
        r = Run(name)
        print(f"== {name}  ({r.dir})", flush=True)
        try:
            r.fresh_infra()
            r.spark_jobs()
            acc, extra = SCENARIOS[name](r)
            keep = ["sent_by_kind", "outcomes", "report_rows", "duplicate_report_rows",
                    "requests_delivered_more_than_once", "result_messages_including_duplicates",
                    "latency_s", "PASS"]
            results[name] = {**{k: acc.get(k) for k in keep}, **extra}
        except Exception as e:  # noqa: BLE001 - record and continue with the next scenario
            results[name] = {"PASS": False, "error": f"{type(e).__name__}: {e}"}
        finally:
            restore_scan()
            r.stop_all()
        print(json.dumps(results[name], indent=2), flush=True)
        json.dump(results[name], open(f"{r.dir}/result.json", "w"), indent=2)
    print("SUMMARY", json.dumps({k: v.get("PASS") for k, v in results.items()}))


if __name__ == "__main__":
    main()
