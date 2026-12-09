"""NeuroStream review app: a small web server in front of the event-driven pipeline, for people.

    New study     upload an fMRI scan (.npy or .csv, one subject's visual-cortex voxels) or pick a catalog trial;
                  it is sent to the `uploads` topic exactly like a hospital upload, then validated, generated,
                  and (for uploaded scans, always) parked for review
    Review queue  drafts waiting in NEEDS_REVIEW: approve, correct, reject, or send back to the GPU; dead studies
                  can be sent back too. Each decision is published by events/review.py as an event on study.events
    Studies       every study with its state; a study page shows the scan, its events, and the final report

Reads the Delta read models (the lake writer keeps them a few seconds behind Kafka) and writes only to Kafka:
the orchestrator's state machine stays the only thing that decides what a decision does.

Standard library HTTP server, no framework. Every request needs the access token printed at start (a cookie is
set after the first visit to /?token=...).

    python events/review_app.py [--port 8050] [--host 0.0.0.0] [--token TOKEN]
"""
import argparse
import hashlib
import io
import json
import os
import secrets
import socket
import sys
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(os.path.dirname(HERE), "pipeline")]
import envelope as E  # noqa: E402
import review as RV  # noqa: E402
import statemachine as M  # noqa: E402
import uploads as U  # noqa: E402
from common import ITEMS, MANIFEST, MODEL_VERSION, PRODUCER_CONF, PROMPTS, REFERENCES, TASKS, bootstrap  # noqa: E402

PAGE = os.path.join(HERE, "review_app.html")        # the first, standalone version: still served at /classic
SITE = os.path.join(os.path.dirname(HERE), "demo", "site")   # the website: recorded-run pages + the live Review desk
TYPES = {".html": "text/html; charset=utf-8", ".js": "text/javascript; charset=utf-8", ".json": "application/json",
         ".css": "text/css; charset=utf-8", ".png": "image/png", ".svg": "image/svg+xml"}
LIVE_FLAG = '<script>window.NS_LIVE = true; if (!location.hash) location.hash = "#desk";</script>\n'
NOT_PUBLIC = {"data/desk.json"}   # the artifact's offline data: full NSD scans, not redistributed
GRID = (12, 24)            # scan shown as 12 x 24 blocks of averaged voxels, like the demo site
MAX_BODY = 8 << 20         # a subject's scan is ~18k voxels: 8 MB is plenty even as CSV
PUBLIC_MAX_BODY = 1 << 20  # public mode: a float32/float64 .npy is <= 150 KB, a CSV of one scan ~250 KB
CSP = ("default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; "
       "font-src 'self' https://fonts.gstatic.com; img-src 'self' data: blob:; connect-src 'self'; frame-ancestors 'none'; "
       "base-uri 'none'; form-action 'none'")


class Limits:
    """Public mode budgets: per client and overall, in sliding windows, plus a disk cap on store/uploads.
    The client is Cloudflare's CF-Connecting-IP (the app then listens on 127.0.0.1 only, behind the tunnel)."""

    BUDGETS = {"upload": [(10, 600), (120, 3600)], "submit": [(30, 600), (300, 3600)], "review": [(120, 600), (1000, 3600)]}

    def __init__(self, disk_mb=500):
        self.disk_mb, self.hits, self.lock = disk_mb, {}, threading.Lock()
        self._disk = (0.0, 0)

    def take(self, kind, client):
        t = time.time()
        with self.lock:
            (n1, w1), (n2, w2) = self.BUDGETS[kind]
            mine = self.hits.setdefault((kind, client), [])
            alls = self.hits.setdefault((kind, "*"), [])
            mine[:] = [x for x in mine if t - x < w1]
            alls[:] = [x for x in alls if t - x < w2]
            if len(mine) >= n1:
                raise PermissionError(f"too many {kind}s from you: at most {n1} per {w1 // 60} min, try again in {int(w1 - (t - mine[0])) + 1} s")
            if len(alls) >= n2:
                raise PermissionError(f"the public demo has reached its limit of {n2} {kind}s per hour; try again later")
            if kind == "upload" and self.disk() > self.disk_mb * 1e6:
                raise PermissionError("upload storage for the public demo is full")
            mine.append(t)
            alls.append(t)

    def disk(self):
        t, n = self._disk
        if time.time() - t > 30:
            n = sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk(U.DIR) for f in fs) if os.path.isdir(U.DIR) else 0
            self._disk = (time.time(), n)
        return n
TASK_NAMES = {"coco-caption": "Describe the scene", "coco-caption-previous": "Describe the previous scene",
              "coco-qa": "Short-answer question", "a-okvqa": "Multiple-choice question"}


class Lake:
    """The Delta read models, re-read at most every `ttl` seconds (the UI polls)."""

    def __init__(self, ttl=2.0):
        self.ttl, self.cache, self.lock = ttl, {}, threading.Lock()

    def __call__(self, name):
        with self.lock:
            t, df = self.cache.get(name, (0, None))
            if time.time() - t > self.ttl:
                df = RV.table(name)
                self.cache[name] = (time.time(), df)
            return df


class Catalog:
    """Static store files: which catalog trials exist, their questions and answer keys, and the scans."""

    def __init__(self):
        self.items = pd.read_parquet(ITEMS)
        self.manifest = pd.read_parquet(MANIFEST).set_index(["subject", "split", "sample"]).sort_index()
        refs = pd.read_parquet(REFERENCES)
        self.refs = {(int(r.subject), r.split, r.sample, r.task, int(r.chat_idx)): json.loads(r.answers) for r in refs.itertuples()}
        self._prompts, self._store = None, None

    def prompts(self):
        if self._prompts is None:
            import pickle
            self._prompts = pickle.load(open(PROMPTS, "rb"))
        return self._prompts

    def store(self):
        if self._store is None:
            from generator import ScanStore
            self._store = ScanStore()
        return self._store

    def question(self, subject, split, sample, task, chat_idx):
        """What the model is asked, as plain text (the instruction without the <fMRI> token)."""
        if split == U.SPLIT:
            m = U.meta(subject, sample)
            if not m:
                return None, None
            return m.get("question"), m.get("choices")
        try:
            rec = self.prompts()[task][f"subject_{subject}-{split}-{sample}"][int(chat_idx)]
        except (KeyError, TypeError, ValueError):
            return None, None
        text = rec["chat"][0]["content"].replace("<fMRI>", "").strip()
        if task == "a-okvqa":
            q, _, rest = text.partition("\nMultiple Choices:\n")
            return q.strip(), [line[3:] for line in rest.split("\n\n")[0].splitlines() if line[1:3] == ". "]
        if task == "coco-qa":
            return text.split("\nAnswer the question")[0].strip(), None
        return None, None

    def answers(self, subject, split, sample, task, chat_idx):
        a = self.refs.get((int(subject), split, sample, task, int(chat_idx)))
        if a is None:
            return None
        flat = a if isinstance(a, list) else [a]
        return [str(x if isinstance(x, str) else (x[0] if x else "")) for x in flat if x][:5]

    def blocks(self, subject, split, sample):
        try:
            v = self.store().get(int(subject), split, sample).astype(np.float64)
        except LookupError as e:
            return {"error": str(e)}
        b = [round(float(x.mean()), 3) for x in np.array_split(v, GRID[0] * GRID[1])]
        return {"grid": list(GRID), "values": b, "n_voxels": int(v.size)}


def jdefault(o):
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating,)):
        return None if np.isnan(o) else float(o)
    if isinstance(o, (pd.Timestamp,)):
        return o.timestamp()
    return str(o)


def finite(o):
    """JSON has no NaN: browsers refuse it (Python's json accepts it, which hides the problem)."""
    if isinstance(o, float):
        return o if np.isfinite(o) else None
    if isinstance(o, dict):
        return {k: finite(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [finite(v) for v in o]
    return o


def clean(row):
    """A pandas row as JSON-safe dict (NaN -> None)."""
    out = {}
    for k, v in dict(row).items():
        if isinstance(v, float) and np.isnan(v):
            v = None
        out[k] = v
    return out


def flags_of(v):
    if isinstance(v, str):
        try:
            return json.loads(v)
        except ValueError:
            return [v]
    return list(v) if v is not None and not (isinstance(v, float) and np.isnan(v)) else []


class App:
    def __init__(self, token, public=False):
        self.token, self.public = token, public
        self.limits = Limits() if public else None
        self.lake, self.cat = Lake(), Catalog()
        self._producer, self.plock = None, threading.Lock()
        self.started = time.time()

    @property
    def producer(self):
        with self.plock:
            if self._producer is None:
                from confluent_kafka import Producer
                self._producer = Producer({**PRODUCER_CONF, "bootstrap.servers": bootstrap(), "enable.idempotence": True,
                                           "acks": "all", "linger.ms": 5})
            return self._producer

    # ---- writes -----------------------------------------------------------------------------------
    def send_upload(self, subject, split, sample, task, chat_idx=0, priority="routine", who=None):
        """The same wire format as pipeline/replay.py: the validator cannot tell the two apart."""
        rid = str(uuid.uuid4())
        req = {"request_id": rid, "attempt": 0, "subject": int(subject), "split": split, "sample": sample, "task": task,
               "chat_idx": int(chat_idx), "model_version": MODEL_VERSION, "ts": time.time(),
               "run_id": f"review-app:{who or 'anonymous'}"[:64], "priority": priority}
        self.producer.produce(E.TOPIC_UPLOADS, key=rid, value=json.dumps(req))
        if self.producer.flush(30):
            raise RuntimeError("Kafka did not acknowledge the upload within 30 s")
        return rid

    def decide(self, rid, body):
        action, reviewer = body.get("action"), (body.get("reviewer") or "").strip()[:40]
        if action not in RV.ACTIONS:
            raise ValueError(f"unknown action {action}")
        if not reviewer:
            raise ValueError("enter your name: every decision records who made it")
        row = RV.status(rid)
        if row is None:
            raise ValueError("unknown study")
        allowed = {"NEEDS_REVIEW": {"approve", "edit", "reject", "requeue"}, "DEAD": {"requeue"}}.get(row["state"], set())
        if action not in allowed:
            raise ValueError(f"this study is {row['state']}: {action} is not possible now")
        draft = (body.get("draft") or "").strip()[:2000] or None
        if action == "edit" and not draft:
            raise ValueError("write the corrected text")
        ev = RV.publish(rid, action, reviewer, draft=draft, reason=(body.get("reason") or "").strip()[:80] or None,
                        note=(body.get("note") or "").strip()[:500] or None, row=row, producer=self.producer)
        self.producer.flush(30)
        return {"event_id": ev["event_id"], "type": ev["type"]}

    # ---- reads ------------------------------------------------------------------------------------
    def overview(self):
        st = self.lake("study_status")
        counts = st.state.value_counts().to_dict() if len(st) else {}
        studies = []
        if len(st):
            rep = self.lake("reports")
            pend = self.lake("pending_drafts")
            up = self.lake("events")
            req = {}
            if len(up):
                for r in up[up.type == "StudyUploaded"].itertuples():
                    try:
                        req[r.request_id] = json.loads(r.payload)
                    except ValueError:
                        pass
            drafts = {}
            for df in (pend.sort_values("ts") if len(pend) else pend, rep):
                if len(df):
                    drafts.update(dict(zip(df.request_id, df.draft)))
            for r in st.sort_values("updated_ts", ascending=False).itertuples():
                q = req.get(r.request_id, {})
                studies.append({"id": r.request_id, "state": r.state, "attempt": int(r.attempt), "updated_ts": r.updated_ts,
                                "first_ts": r.first_ts, "review": r.review if isinstance(r.review, str) else None,
                                "flags": flags_of(r.review_flags), "subject": q.get("subject"), "split": q.get("split"),
                                "sample": q.get("sample"), "task": q.get("task"), "source": q.get("run_id"),
                                "draft": drafts.get(r.request_id)})
        return {"counts": counts, "studies": studies, "policy": M.load_policy(), "lake": "" if self.public else RV.LAKE, "public": self.public,
                "server_ts": time.time(), "tasks": TASK_NAMES, "subjects": {s: U.n_voxels(s) for s in range(1, 9)}}

    def study(self, rid):
        ev = self.lake("events")
        ev = ev[ev.request_id == rid].sort_values(["ts", "offset"]) if len(ev) else ev
        st = self.lake("study_status")
        st = st[st.request_id == rid] if len(st) else st
        if not len(ev) and not len(st):
            return None
        events = []
        req = {}
        for r in ev.itertuples():
            try:
                p = json.loads(r.payload) if isinstance(r.payload, str) else r.payload
            except ValueError:
                p = r.payload
            if r.type == "StudyUploaded" and isinstance(p, dict):
                req = p
            events.append({"type": r.type, "ts": r.ts, "attempt": int(r.attempt), "producer": r.producer, "payload": p})
        out = {"id": rid, "status": clean(st.iloc[0]) if len(st) else None, "events": events, "request": req}
        if out["status"]:
            out["status"]["review_flags"] = flags_of(out["status"].get("review_flags"))
        for name, key in (("reports", "report"), ("dead_letters", "dead")):
            t = self.lake(name)
            t = t[t.request_id == rid] if len(t) else t
            out[key] = clean(t.sort_values("ts").iloc[-1]) if len(t) else None
        pend = self.lake("pending_drafts")
        pend = pend[pend.request_id == rid].sort_values("ts") if len(pend) else pend
        out["pending"] = clean(pend.iloc[-1]) if len(pend) else None
        rv = self.lake("reviews")
        rv = rv[rv.request_id == rid].sort_values("ts") if len(rv) else rv
        out["reviews"] = [{**clean(r), "flags": flags_of(r["flags"])} for _, r in rv.iterrows()]
        if req.get("subject") is not None:
            s, sp, smp, t, ci = int(req["subject"]), req["split"], req["sample"], req["task"], int(req.get("chat_idx") or 0)
            out["question"], out["choices"] = self.cat.question(s, sp, smp, t, ci)
            out["answers"] = self.cat.answers(s, sp, smp, t, ci) if sp != U.SPLIT else None
            out["upload"] = U.meta(s, smp) if sp == U.SPLIT else None
            out["scan"] = self.cat.blocks(s, sp, smp)
        return out

    def catalog(self, subject, task, n=12, seed=None):
        it = self.cat.items
        it = it[(it.subject == int(subject)) & (it.task == task)]
        if not len(it):
            return []
        rows = it.sample(n=min(n, len(it)), random_state=seed if seed is not None else int(time.time()) % 100000)
        out = []
        for r in rows.itertuples():
            q, ch = self.cat.question(int(r.subject), r.split, r.sample, r.task, int(r.chat_idx))
            out.append({"subject": int(r.subject), "split": r.split, "sample": r.sample, "task": r.task,
                        "chat_idx": int(r.chat_idx), "question": q, "choices": ch, "has_scan": not self.public})
        return out

    def scan_npy(self, subject, sample):
        """A catalog scan as a .npy file, so a reviewer can try the upload path with real data."""
        v = self.cat.store().get(int(subject), "test", sample)
        buf = io.BytesIO()
        np.save(buf, v)
        return buf.getvalue()


def parse_scan(raw, filename):
    """.npy (any shape with one subject's voxels) or text (CSV / whitespace / one value per line)."""
    name = (filename or "").lower()
    if raw[:6] == b"\x93NUMPY" or name.endswith(".npy"):
        try:
            return np.load(io.BytesIO(raw), allow_pickle=False)
        except Exception as e:  # noqa: BLE001 - any parse error is the uploader's to fix
            raise ValueError(f"not a readable .npy file ({e})")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise ValueError("upload a .npy file or a text file of numbers (CSV)")
    vals = text.replace(",", " ").replace(";", " ").split()
    try:
        return np.array([float(x) for x in vals], dtype=np.float32)
    except ValueError:
        raise ValueError("the text file contains something that is not a number (a header row?)")


def make_handler(app):
    class H(BaseHTTPRequestHandler):
        server_version = "NeuroStreamReview/1"

        def log_message(self, fmt, *a):  # one compact line per request, no query strings (they can hold the token)
            sys.stderr.write(f"{time.strftime('%H:%M:%S')} {self.command} {urlparse(self.path).path} {a[1] if len(a) > 1 else ''}\n")

        def send(self, code, body, ctype="application/json", headers=()):
            if not isinstance(body, (bytes, bytearray)):
                body = json.dumps(finite(json.loads(json.dumps(body, default=jdefault))), allow_nan=False).encode() if ctype == "application/json" else str(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Content-Security-Policy", CSP)
            self.send_header("X-Frame-Options", "DENY")
            self.send_header("Referrer-Policy", "no-referrer")
            for k, v in headers:
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)

        def static(self, path):
            """The website, with the live flag injected into index.html. Only files inside demo/site."""
            rel = "index.html" if path in ("/", "/index.html") else path.lstrip("/")
            full = os.path.realpath(os.path.join(SITE, rel))
            if not full.startswith(os.path.realpath(SITE) + os.sep) or not os.path.isfile(full):
                return self.send(404, "not found", "text/plain")
            if app.public and rel in NOT_PUBLIC:
                return self.send(403, "not served on the public link", "text/plain")
            body = open(full, "rb").read()
            if rel == "index.html":
                body = body.replace(b"<head>", b"<head>\n" + LIVE_FLAG.encode(), 1)
            return self.send(200, body, TYPES.get(os.path.splitext(full)[1], "application/octet-stream"))

        def authed(self):
            c = self.headers.get("Cookie", "")
            got = dict(p.strip().split("=", 1) for p in c.split(";") if "=" in p).get("ns_token", "")
            return secrets.compare_digest(got, app.token)

        def body(self):
            n, cap = int(self.headers.get("Content-Length") or 0), PUBLIC_MAX_BODY if app.public else MAX_BODY
            if n > cap:
                raise ValueError(f"file too large ({n / 1e6:.1f} MB, limit {cap / 1e6:.0f} MB)")
            return self.rfile.read(n)

        def do_GET(self):
            u = urlparse(self.path)
            q = {k: v[0] for k, v in parse_qs(u.query).items()}
            if u.path == "/" and "token" in q:
                if secrets.compare_digest(q["token"].strip().strip(".,;:)>]\"'`*_"), app.token):
                    return self.send(303, b"", "text/plain", [("Location", "/"), ("Set-Cookie",
                                     f"ns_token={app.token}; HttpOnly; SameSite=Lax; Path=/; Max-Age=604800{'; Secure' if app.public else ''}")])
                return self.send(403, "Wrong token.", "text/plain")
            if not self.authed():
                return self.send(401, "Not signed in: open the full link with ?token=... (if you followed it from another site and see this, paste the link into the address bar instead).", "text/plain")
            try:
                if u.path == "/classic":
                    return self.send(200, open(PAGE, "rb").read(), "text/html; charset=utf-8")
                if u.path == "/" or not u.path.startswith("/api/"):
                    return self.static(u.path)
                if u.path == "/api/overview":
                    return self.send(200, app.overview())
                if u.path.startswith("/api/study/"):
                    s = app.study(u.path.rsplit("/", 1)[1])
                    return self.send(200, s) if s else self.send(404, {"error": "No such study yet. A new upload "
                                                                                 "takes a few seconds to reach the lake."})
                if u.path == "/api/catalog":
                    return self.send(200, app.catalog(q.get("subject", 1), q.get("task", "coco-caption")))
                if u.path == "/api/scan.npy":
                    if app.public:   # NSD scans are not redistributed through a public link
                        return self.send(403, {"error": "scan downloads are off on the public link"})
                    data = app.scan_npy(q["subject"], q["sample"])
                    return self.send(200, data, "application/octet-stream",
                                     [("Content-Disposition", f'attachment; filename="subject{int(q["subject"])}_{q["sample"]}.npy"')])
                if u.path == "/api/learn":
                    return self.send(200, RV.learn(min_n=int(q.get("min_n", 5))) or {"reviews": 0})
                return self.send(404, {"error": "not found"})
            except (LookupError, ValueError, KeyError) as e:
                return self.send(400, {"error": str(e)})

        def do_POST(self):
            u = urlparse(self.path)
            q = {k: v[0] for k, v in parse_qs(u.query).items()}
            if not self.authed():
                return self.send(401, {"error": "not signed in"})
            if self.headers.get("X-NS") != "1":  # same-origin fetch only (a cross-site form cannot set this header)
                return self.send(403, {"error": "missing X-NS header"})
            client = self.headers.get("CF-Connecting-IP") or self.client_address[0]
            try:
                if app.public:
                    app.limits.take("upload" if u.path == "/api/upload" else "submit" if u.path == "/api/submit" else "review", client)
                if u.path == "/api/upload":
                    raw = self.body()
                    subject, task = int(q.get("subject", 0)), q.get("task", "")
                    vox = parse_scan(raw, q.get("filename"))
                    sample = U.save(subject, vox, task, q.get("question"), json.loads(q.get("choices") or "[]"),
                                    filename=(q.get("filename") or "")[:120], uploader=(q.get("who") or "")[:40])
                    rid = app.send_upload(subject, U.SPLIT, sample, task, 0, q.get("priority", "routine"), q.get("who"))
                    return self.send(200, {"request_id": rid, "sample": sample,
                                           "sha256": U.meta(subject, sample)["sha256"]})
                body = json.loads(self.body() or b"{}")
                if u.path == "/api/submit":
                    s, smp, t, ci = int(body["subject"]), body["sample"], body["task"], int(body.get("chat_idx", 0))
                    if t not in TASKS:
                        raise ValueError("unknown draft type")
                    rid = app.send_upload(s, "test", smp, t, ci, body.get("priority", "routine"), body.get("who"))
                    return self.send(200, {"request_id": rid})
                if u.path.startswith("/api/review/"):
                    return self.send(200, app.decide(u.path.rsplit("/", 1)[1], body))
                return self.send(404, {"error": "not found"})
            except (ValueError, KeyError, LookupError) as e:
                return self.send(400, {"error": str(e)})
            except PermissionError as e:
                return self.send(429, {"error": str(e)})
            except RuntimeError as e:
                return self.send(503, {"error": str(e)})
    return H


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--port", type=int, default=int(os.environ.get("NS_APP_PORT", 8050)))
    ap.add_argument("--token", default=os.environ.get("NS_APP_TOKEN"))
    ap.add_argument("--public", action="store_true",
                    help="behind a public tunnel: listen on 127.0.0.1, no scan downloads, rate limits, 1 MB uploads, Secure cookie")
    args = ap.parse_args()
    token = args.token or secrets.token_hex(12)   # letters and digits only: survives copy-paste and chat formatting
    if args.public:
        args.host = "127.0.0.1"
    app = App(token, public=args.public)
    srv = ThreadingHTTPServer((args.host, args.port), make_handler(app))
    host = socket.getfqdn()
    link = f"http://localhost:{args.port}/?token={token}"
    info = {"node": host, "port": args.port, "lake": RV.LAKE, "link_after_tunnel": link,
            "tunnel": f"ssh -N -L {args.port}:{host}:{args.port} <you>@<login node>",
            "token_sha256": hashlib.sha256(token.encode()).hexdigest()[:12], "public": args.public}
    print("review_app running", json.dumps(info), flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
