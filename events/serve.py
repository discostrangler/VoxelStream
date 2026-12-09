"""Run the whole event-driven pipeline with the review app in front, until stopped.

Fresh broker and a fresh lake (NS_LAKE, default lake_app/) every start: studies do not survive a restart.
Uploaded scans do (store/uploads/). Then the Spark validator, orchestrator and lake writer, the retry relay,
the GPU workers, and events/review_app.py. Logs in runs/serve_<time>/.

    python events/serve.py --dry-run 0.5          CPU only: placeholder drafts, for trying the app
    python events/serve.py --workers 1            real MindLLM (needs a GPU; batch size via --batch-size)
    python events/serve.py --hours 2              stop by itself after 2 h (default: run until killed)
    python events/serve.py --public ...           also open a Cloudflare quick tunnel (https://<random>.trycloudflare.com);
                                                  the app then listens on 127.0.0.1 only, with review_app.py's public
                                                  limits. The tunnel lives and dies with this script.

Then on your laptop:  ssh -N -L 8050:<node>:8050 <you>@<login node>   and open the link in app.log.
"""
import argparse
import json
import os
import re
import signal
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(os.path.dirname(HERE), "pipeline")]
from common import ROOT  # noqa: E402

os.environ.setdefault("NS_LAKE", f"{ROOT}/lake_app")
import failure_tests as FT  # noqa: E402  (reads NS_LAKE at import)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dry-run", type=float, default=None, metavar="SECONDS", help="placeholder drafts, no GPU")
    ap.add_argument("--workers", type=int, default=1)
    ap.add_argument("--batch-size", type=int, default=8)
    ap.add_argument("--port", type=int, default=8050)
    ap.add_argument("--hours", type=float, default=None)
    ap.add_argument("--token", default=None)
    ap.add_argument("--public", action="store_true")
    ap.add_argument("--cloudflared", default=os.environ.get("CLOUDFLARED", "cloudflared"))
    args = ap.parse_args()

    r = FT.Run("serve")
    new = f"{ROOT}/runs/serve_{time.strftime('%Y%m%d_%H%M%S')}"
    os.rename(r.dir, new)
    r.dir = new
    stop = {"now": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(now=True))
    signal.signal(signal.SIGINT, lambda *_: stop.update(now=True))
    try:
        r.fresh_infra()
        r.services()
        for i in range(args.workers):
            cmd = [FT.PY_GEN, "events/worker.py", "--worker-id", f"gpu-{'abcdefgh'[i]}", "--batch-size", str(args.batch_size),
                   "--batch-wait", "0.5"]
            if args.dry_run is not None:
                cmd += ["--dry-run", str(args.dry_run)]
            r.start(f"worker{i}", cmd)
        for i in range(args.workers):
            r.wait_log(f"worker{i}", "ready", timeout=900)
        app = [FT.PY_SPARK, "events/review_app.py", "--port", str(args.port)] + (["--token", args.token] if args.token else []) \
            + (["--public"] if args.public else [])
        r.start("app", app)
        r.wait_log("app", "review_app running", timeout=120)
        line = [l for l in open(f"{r.dir}/app.log") if l.startswith("review_app running")][0]
        info = json.loads(line.split(" ", 2)[2])
        if args.public:
            url = None
            for attempt in range(6):   # quick tunnels are rate-limited (429) now and then: retry, keep the stack up
                r.start("tunnel", [args.cloudflared, "tunnel", "--no-autoupdate", "--url", f"http://127.0.0.1:{args.port}"])
                t = time.time()
                while time.time() - t < 60:
                    log = open(f"{r.dir}/tunnel.log").read()
                    m = re.search(r"https://[a-z0-9-]+\.trycloudflare\.com", log)
                    if m or r.procs["tunnel"].poll() is not None or "provisioning failed" in log:
                        url = m.group(0) if m else None
                        break
                    time.sleep(1)
                if url:
                    break
                print(f"tunnel attempt {attempt + 1} failed:", (re.findall(r"provisioning failed.*", log) or ["no URL in 60 s"])[-1], flush=True)
                if r.procs["tunnel"].poll() is None:
                    r.kill("tunnel")
                os.rename(f"{r.dir}/tunnel.log", f"{r.dir}/tunnel_try{attempt + 1}.log")
                time.sleep(45)
            if url is None:
                raise RuntimeError("cloudflared gave no public URL after 6 tries; see tunnel_try*.log")
            token = info["link_after_tunnel"].split("token=", 1)[1]
            info = {**info, "public_link": f"{url}/?token={token}"}
            info.pop("tunnel"); info.pop("link_after_tunnel")
        print("serving", json.dumps({**info, "logs": r.dir, "lake": os.environ["NS_LAKE"]}), flush=True)
        t0 = time.time()
        while not stop["now"] and (args.hours is None or time.time() - t0 < args.hours * 3600):
            dead = [n for n, p in r.procs.items() if p.poll() is not None]
            if dead:
                print("stopped unexpectedly:", dead, "- see their logs in", r.dir, flush=True)
                break
            time.sleep(5)
    finally:
        r.stop_all()
        print("stopped", flush=True)


if __name__ == "__main__":
    main()
