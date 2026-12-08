"""The proposal's performance experiments (Table 3) on the event-driven pipeline with the REAL model on a GPU.

One broker, the three Spark services and the retry relay stay up for the whole run; only the GPU workers
are restarted between configurations. Every step replays its own requests (own log), and the accounting
check (every request ends as a report or a dead-letter, no duplicates) runs on each step.

    capacity   burst of --cap-n requests for each (batch size, lanes) config; lanes = worker processes on
               the one GPU. Capacity = drafts generated per second, and end-to-end = stored per second
    load       steady traffic at 0.5x, 1x and 1.5x capacity (or --load-base-rate), --load-s each
    bursts     100 / 1000 / 5000 requests at once with the best config: time to drain, latency
    parity     the model bench's quality items through the pipeline at batch 1, drafts compared with the
               standalone drafts (bench/out/<tag>/quality_items.parquet)

    python bench/pipeline_bench.py --out bench/out/pipeline_h100 --standalone bench/out/h100/quality_items.parquet
Per step: <out>/<step>/{replay.jsonl, accounting.json, events.parquet}; summary in <out>/summary.json.
"""
import argparse
import json
import os
import signal
import subprocess
import sys
import time

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path[:0] = [f"{ROOT}/events", f"{ROOT}/pipeline"]
os.environ.setdefault("NS_LAKE", f"{ROOT}/lake_events")
import failure_tests as FT  # noqa: E402  (Run: fresh broker + lake, service start/stop helpers)

PY_GEN, PY_SPARK, LAKE = FT.PY_GEN, FT.PY_SPARK, os.environ["NS_LAKE"]
CONFIGS = [(1, 1), (4, 1), (16, 1), (32, 1), (4, 2), (16, 2), (16, 4)]


class Bench(FT.Run):
    def __init__(self, out, dry_run=None):
        self.name, self.dir, self.procs = "bench", out, {}
        self.worker_args = ["--dry-run", str(dry_run)] if dry_run is not None else []
        self.poll_factor = 1
        os.makedirs(out, exist_ok=True)
        self.lanes = None
        self.gpus = 1

    def workers(self, batch, lanes):
        if self.lanes == (batch, lanes):
            return
        for w in [k for k in self.procs if k.startswith("gpu")]:
            if self.procs[w].poll() is None:
                self.kill(w, signal.SIGTERM)
            del self.procs[w]
        for i in range(lanes):
            # each worker's log is per config, so wait_log sees this config's "ready"
            self.start(f"gpu{i}_b{batch}_l{lanes}", [PY_GEN, "events/worker.py", "--worker-id", f"gpu{i}",
                                                    "--batch-size", str(batch),
                                                    "--poll-size", str(batch * self.poll_factor), *self.worker_args],
                       # several GPUs: lanes round-robin, one GPU each; one GPU: unchanged (all lanes share it)
                       env={"CUDA_VISIBLE_DEVICES": str(i % self.gpus)} if self.gpus > 1 else None)
        for i in range(lanes):
            self.wait_log(f"gpu{i}_b{batch}_l{lanes}", '"event": "ready"', timeout=900)
        self.lanes = (batch, lanes)
        time.sleep(10)  # consumer-group rebalance


def replay(step_dir, *args):
    os.makedirs(step_dir, exist_ok=True)
    cmd = [PY_GEN, "pipeline/replay.py", "--topic", "uploads", "--log", f"{step_dir}/replay.jsonl", *map(str, args)]
    r = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True)
    open(f"{step_dir}/replay.out", "w").write(r.stdout + r.stderr)
    return json.loads(r.stdout.strip().splitlines()[-1])


def account(step_dir, wait):
    out = f"{step_dir}/accounting.json"
    r = subprocess.run([PY_SPARK, "events/accounting.py", "--log", f"{step_dir}/replay.jsonl", "--wait", str(wait),
                        "--out", out], cwd=ROOT, capture_output=True, text=True)
    open(f"{step_dir}/accounting.err", "w").write(r.stderr)
    acc = json.load(open(out))
    from deltalake import DeltaTable
    ids = set(pd.read_json(f"{step_dir}/replay.jsonl", lines=True).request_id)
    ev = DeltaTable(f"{LAKE}/events").to_pandas()
    ev = ev[ev.request_id.isin(ids)][["request_id", "type", "ts", "attempt", "producer", "payload"]]
    ev.to_parquet(f"{step_dir}/events.parquet", index=False)
    first = lambda t: ev[ev.type == t].groupby("request_id").ts.min()  # noqa: E731
    up, st, gen, sto = first("StudyUploaded"), first("DraftStarted"), first("DraftGenerated"), first("DraftStored")
    n = len(gen)
    acc["throughput"] = {
        "generated": n, "stored": int(len(sto)),
        # GPU capacity: drafts per second while the workers were busy
        "gpu_drafts_per_s": (n - 1) / (gen.max() - st.min()) if n > 1 else None,
        # what the whole pipeline delivered: stored reports per second, first upload to last stored
        "e2e_reports_per_s": len(sto) / (sto.max() - up.min()) if len(sto) else None,
        "drain_s": float(sto.max() - up.min()) if len(sto) else None,
    }
    sizes = ev.loc[ev.type == "DraftStarted", "payload"].map(lambda p: json.loads(p).get("batch_size")).dropna()
    acc["batching"] = {
        # Each pass appears once per request it contains. Weight each row by 1 / pass size.
        "mean_requests_per_pass": round(len(sizes) / (1 / sizes).sum(), 2) if len(sizes) else None,
        "requests_by_pass_size": sizes.astype(int).value_counts().sort_index().to_dict(),
    }
    return acc


def keep(acc):
    k = ["PASS", "outcomes", "duplicate_report_rows", "wasted_gpu_generations", "draft_skipped_events",
         "studies_split_across_partitions", "broken_causation_links", "latency_s", "throughput", "batching"]
    return {x: acc.get(x) for x in k}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--standalone", default=None)
    ap.add_argument("--cap-n", type=int, default=600)
    ap.add_argument("--load-s", type=int, default=120)
    ap.add_argument("--load-base-rate", type=float, help="fixed requests/s at 1x, for comparisons at matched load")
    ap.add_argument("--steps", nargs="+", default=["capacity", "load", "bursts", "parity"])
    ap.add_argument("--configs", default=None, help="e.g. 1x1,16x2 (batch x lanes)")
    ap.add_argument("--bursts", type=int, nargs="+", default=[100, 1000, 5000])
    ap.add_argument("--parity-n", type=int, default=0, help="send only the first N standalone items (0 = all)")
    ap.add_argument("--poll-factor", type=int, default=8, help="worker pulls batch x this per round (1 = naive)")
    ap.add_argument("--coalesce-ms", type=int, help="enable the subject-aware worker wait, in milliseconds")
    ap.add_argument("--strict", action="store_true", help="exit 1 if any step fails accounting (gates a chained job)")
    ap.add_argument("--gpus", type=int, default=1, help="spread worker lanes round-robin over this many GPUs")
    ap.add_argument("--dry-run", type=float, default=None, help="CPU check of this script: fake S-second drafts")
    args = ap.parse_args()
    if args.coalesce_ms is not None and args.coalesce_ms < 0:
        ap.error("--coalesce-ms must be nonnegative")
    if args.load_base_rate is not None and not (0 < args.load_base_rate < float("inf")):
        ap.error("--load-base-rate must be finite and positive")
    out = os.path.abspath(args.out)
    configs = [tuple(map(int, c.split("x"))) for c in args.configs.split(",")] if args.configs else CONFIGS
    b = Bench(out, args.dry_run)
    b.poll_factor = args.poll_factor
    b.gpus = args.gpus
    if args.coalesce_ms is not None:
        b.worker_args.extend(["--coalesce-ms", str(args.coalesce_ms)])
    summ_path = f"{out}/summary.json"
    S = json.load(open(summ_path)) if os.path.exists(summ_path) else {}

    def save(key, val):
        if args.coalesce_ms is not None:
            val = {**val, "coalesce_ms": args.coalesce_ms}
        S[key] = val
        json.dump(S, open(summ_path, "w"), indent=2, default=str)
        print(key, json.dumps(val, default=str), flush=True)

    try:
        b.fresh_infra(); b.services()
        if "capacity" in args.steps:
            for bs, lanes in configs:
                b.workers(bs, lanes)
                d = f"{out}/capacity_b{bs}_l{lanes}"
                replay(d, "--burst", args.cap_n, "--seed", 100 + bs * 10 + lanes, "--run-id", f"cap_b{bs}_l{lanes}")
                save(f"capacity_b{bs}_l{lanes}", {"batch": bs, "lanes": lanes, "gpus": min(lanes, b.gpus), **keep(account(d, 1800))})
        caps = {k: v for k, v in S.items() if k.startswith("capacity_") and v["throughput"]["e2e_reports_per_s"]}
        best = max(caps.values(), key=lambda v: v["throughput"]["e2e_reports_per_s"]) if caps else {"batch": 16, "lanes": 2, "throughput": {"e2e_reports_per_s": 10.0}}
        cap = best["throughput"]["e2e_reports_per_s"]
        save("best_config", {"batch": best["batch"], "lanes": best["lanes"], "gpus": best.get("gpus", 1), "e2e_reports_per_s": cap})
        if "load" in args.steps:
            b.workers(best["batch"], best["lanes"])
            base_rate = args.load_base_rate if args.load_base_rate is not None else cap
            for f in (0.5, 1.0, 1.5):
                d = f"{out}/load_{f}x"
                rate = round(f * base_rate, 2)
                replay(d, "--rate", rate, "--count", int(rate * args.load_s), "--seed", int(f * 10), "--run-id", f"load_{f}x")
                save(f"load_{f}x", {"rate": rate, **keep(account(d, 1800))})
        if "bursts" in args.steps:
            b.workers(best["batch"], best["lanes"])
            for n in args.bursts:
                d = f"{out}/burst_{n}"
                replay(d, "--burst", n, "--seed", n, "--run-id", f"burst_{n}")
                save(f"burst_{n}", {"n": n, **keep(account(d, 3600))})
        if "parity" in args.steps and args.standalone and os.path.exists(args.standalone):
            b.workers(1, 1)
            d = f"{out}/parity"
            items = args.standalone
            if args.parity_n:
                items = f"{out}/parity_items.parquet"
                sa_all = pd.read_parquet(args.standalone)  # random across tasks/subjects, not the first N
                sa_all.sample(n=min(args.parity_n, len(sa_all)), random_state=0).to_parquet(items, index=False)
            replay(d, "--items", items, "--run-id", "parity")
            acc = account(d, 3600)
            from deltalake import DeltaTable
            rep = DeltaTable(f"{LAKE}/reports").to_pandas()
            sent = pd.read_json(f"{d}/replay.jsonl", lines=True)
            rep = rep[rep.request_id.isin(set(sent.request_id))]
            sa = pd.read_parquet(args.standalone)
            m = rep.merge(sa[["subject", "split", "sample", "task", "chat_idx", "pred"]],
                          on=["subject", "split", "sample", "task", "chat_idx"], how="inner")
            m["same"] = m.draft == m.pred
            m[["subject", "sample", "task", "chat_idx", "draft", "pred", "same"]].to_parquet(f"{d}/compared.parquet", index=False)
            save("parity", {"compared": len(m), "identical": int(m.same.sum()), "identical_frac": float(m.same.mean()) if len(m) else None,
                            "by_task": m.groupby("task").same.mean().to_dict(), **keep(acc)})
    finally:
        b.stop_all()
    model_dir = os.path.dirname(os.path.abspath(args.standalone)) if args.standalone else None
    r = subprocess.run([PY_GEN, "bench/plots.py", "--pipeline", out, "--out", f"{out}/figures",
                        *(["--model", model_dir] if model_dir else [])], cwd=ROOT, capture_output=True, text=True)
    print(r.stdout + r.stderr[-2000:], flush=True)
    failed = [k for k, v in S.items() if isinstance(v, dict) and v.get("PASS") is False]
    print("DONE", "failed steps:", failed, "figures exit", r.returncode, flush=True)
    if args.strict and (failed or r.returncode):
        sys.exit(1)


if __name__ == "__main__":
    main()
