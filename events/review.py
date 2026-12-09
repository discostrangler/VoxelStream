"""Human review for the event-driven pipeline: the review queue, reviewer decisions, and learning from them.

A draft that trips a review flag waits in NEEDS_REVIEW (see statemachine.review_flags); a dead study can be
sent back to the GPU. Reviewers act by publishing events to study.events, like every other producer, so a
decision is replayable, audited (who, when, why) and goes through the orchestrator's state machine:

    python events/review.py queue [--dead]                      what is waiting (and, with --dead, what can be redriven)
    python events/review.py show REQUEST_ID                     one study: state, draft, events, earlier reviews
    python events/review.py approve REQUEST_ID --reviewer NAME [--note ...]
    python events/review.py edit    REQUEST_ID --reviewer NAME --draft "corrected text" [--note ...]
    python events/review.py reject  REQUEST_ID --reviewer NAME --reason wrong_scan [--note ...]
    python events/review.py requeue REQUEST_ID --reviewer NAME [--note ...]      (NEEDS_REVIEW or DEAD -> GPU again)
    python events/review.py bot [--idle 60] [--delay 2]         simulated reviewer for tests and the demo (see Bot)
    python events/review.py learn [--apply] [--min-n 20]        what the reviews say: per-flag outcomes, a policy
                                                                suggestion, and the feedback set for fine-tuning

Reads the Delta read models (needs the deltalake package: $PY_SPARK), writes to Kafka.
"""
import argparse
import hashlib
import json
import os
import sys
import time
import uuid

import pandas as pd
from deltalake import DeltaTable
from deltalake.exceptions import TableNotFoundError

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(os.path.dirname(HERE), "pipeline")]
import envelope as E  # noqa: E402
import statemachine as M  # noqa: E402
from common import REFERENCES, STORE, PRODUCER_CONF, bootstrap  # noqa: E402

LAKE = os.environ.get("NS_LAKE", os.path.join(os.path.dirname(HERE), "lake_events"))
POLICY_PATH = os.environ.get("NS_REVIEW_POLICY", f"{STORE}/review_policy.json")
FEEDBACK = os.environ.get("NS_FEEDBACK", f"{LAKE}/feedback")  # next to the lake it came from
ACTIONS = {"approve": "ReviewApproved", "edit": "ReviewEdited", "reject": "ReviewRejected", "requeue": "StudyRequeued"}


def table(name):
    try:
        return DeltaTable(f"{LAKE}/{name}").to_pandas()
    except (TableNotFoundError, FileNotFoundError):
        return pd.DataFrame()


def status(rid=None):
    st = table("study_status")
    if rid is None or not len(st):
        return st
    row = st[st.request_id == rid]
    return row.iloc[0] if len(row) else None


def queue(dead=False):
    """NEEDS_REVIEW studies with their parked draft; with dead=True also dead studies a reviewer could redrive."""
    st = table("study_status")
    if not len(st):
        return pd.DataFrame()
    want = ["NEEDS_REVIEW"] + (["DEAD"] if dead else [])
    q = st[st.state.isin(want)].copy()
    pend = table("pending_drafts")
    if len(pend) and len(q):
        last = pend.sort_values("ts").groupby(["request_id", "attempt"]).tail(1)[["request_id", "attempt", "draft", "task", "subject",
                                                                                  "sample", "chat_idx"]]
        q = q.merge(last, on=["request_id", "attempt"], how="left")
    dl = table("dead_letters")
    if dead and len(dl) and len(q):
        q = q.merge(dl[["request_id", "stage", "reason"]], on="request_id", how="left")
    return q.sort_values("updated_ts") if len(q) else q


def publish(rid, action, reviewer, *, draft=None, reason=None, note=None, review_id=None, row=None, producer=None):
    """One reviewer decision as an event. attempt and causation come from the study's current state."""
    row = status(rid) if row is None else row
    if row is None:
        raise SystemExit(f"unknown study {rid}")
    review_id = review_id or uuid.uuid4().hex[:12]
    payload = {"reviewer": reviewer, "review_id": review_id}
    if action == "edit":
        if not draft:
            raise SystemExit("edit needs --draft")
        payload["draft"] = draft
    if action == "reject":
        payload["reason"] = reason or "rejected_by_reviewer"
    if note:
        payload["note"] = note
    ev = E.make(ACTIONS[action], rid, payload, attempt=int(row["attempt"]), causation_id=row["last_event_id"],
                producer=f"reviewer:{reviewer}", extra=review_id)
    if producer is None:
        from confluent_kafka import Producer
        producer = Producer({**PRODUCER_CONF, "bootstrap.servers": bootstrap()})
        producer.produce(E.TOPIC_EVENTS, key=rid, value=E.dumps(ev))
        producer.flush(30)
    else:
        producer.produce(E.TOPIC_EVENTS, key=rid, value=E.dumps(ev))
    return ev


# ---- simulated reviewer -------------------------------------------------------------------------------
class Bot:
    """Stands in for clinicians in tests and the demo; it uses the answer key, which the model never sees.
        empty / repetitive draft                       -> requeue (try the GPU again)
        QA draft that matches a reference answer       -> approve, otherwise edit to the first reference answer
        caption sharing a content word with a reference -> approve, otherwise edit to the first reference caption
        1 in 12 (by request id)                        -> reject, reason "not_diagnostic" (exercises the path)
        dry-run placeholder draft                      -> approve or edit, half and half by request id
        dead after generation (too_many_retries, ...)  -> requeue once
    """
    STOP = {"a", "an", "the", "of", "in", "on", "with", "and", "is", "are", "at", "to", "it", "its", "this", "that"}

    def __init__(self, name="sim-reviewer"):
        self.name, self.done = name, set()
        ref = pd.read_parquet(REFERENCES)
        self.ref = {(int(r.subject), r.sample, r.task, int(r.chat_idx)): json.loads(r.answers) for r in ref.itertuples()}

    def refs(self, row):
        try:
            a = self.ref.get((int(row["subject"]), row["sample"], row["task"], int(row["chat_idx"])))
        except (TypeError, ValueError, KeyError):
            return []
        return [str(x) for x in (a if isinstance(a, list) else [a])] if a is not None else []

    def decide(self, row):
        if row["state"] == "DEAD":
            if row.get("stage") == "generate" and int(row.get("n_requeues") or 0) == 0:
                return "requeue", {"note": f"redrive after {row.get('reason')}"}
            return None, {}
        flags = json.loads(row["review_flags"]) if isinstance(row.get("review_flags"), str) else (row.get("review_flags") or [])
        if "uploaded_scan" in flags:  # no answer key: only a person can judge an uploaded scan
            return None, {}
        draft = row.get("draft") if isinstance(row.get("draft"), str) else ""
        if "empty_draft" in flags or "repetitive_draft" in flags:
            return "requeue", {"note": ",".join(flags)}
        if int(hashlib.sha256(row["request_id"].encode()).hexdigest()[:8], 16) % 12 == 0:
            return "reject", {"reason": "not_diagnostic"}
        refs = self.refs(row)
        if draft.startswith("[dry-run draft]"):  # a placeholder has no content to judge: split by id, to exercise both paths
            h = int(hashlib.sha256(row["request_id"].encode()).hexdigest()[8:16], 16) % 2
            return ("approve", {"note": "dry-run placeholder"}) if h else ("edit", {"draft": refs[0] if refs else "n/a",
                                                                                  "note": "dry-run placeholder"})
        if not refs:
            return "approve", {"note": "no reference to check against"}
        norm = lambda s: " ".join(str(s).lower().strip().rstrip(".").split())  # noqa: E731
        if row["task"] in ("coco-qa", "a-okvqa"):
            ok = norm(draft) in {norm(r) for r in refs} or (row["task"] == "a-okvqa" and norm(draft)[:1] == norm(refs[0])[:1])
        else:
            words = lambda s: set(norm(s).replace(",", " ").split()) - self.STOP  # noqa: E731
            ok = any(words(draft) & words(r) for r in refs)
        return ("approve", {}) if ok else ("edit", {"draft": refs[0], "note": "corrected to the reference"})

    def run(self, idle=60, delay=2.0, dead=True, poll=3.0):
        from confluent_kafka import Producer
        producer = Producer({**PRODUCER_CONF, "bootstrap.servers": bootstrap()})
        last_work, n = time.time(), {}
        while time.time() - last_work < idle:
            q = queue(dead=dead)
            todo = [r for _, r in q.iterrows() if (r["request_id"], int(r["attempt"]), r["state"]) not in self.done] if len(q) else []
            for r in todo:
                if r["state"] == "NEEDS_REVIEW" and not isinstance(r.get("draft"), str):
                    continue  # the lake writer has not landed the parked draft yet
                if r["state"] == "DEAD" and not isinstance(r.get("stage"), str):
                    continue  # nor the dead letter
                action, kw = self.decide(r)
                self.done.add((r["request_id"], int(r["attempt"]), r["state"]))
                if action is None:
                    continue
                time.sleep(delay)  # a human takes a moment
                ev = publish(r["request_id"], action, self.name, row=r, producer=producer, **kw)
                producer.flush(30)
                n[action] = n.get(action, 0) + 1
                last_work = time.time()
                print(json.dumps({"review": action, "request_id": r["request_id"], "attempt": int(r["attempt"]),
                                  "event_id": ev["event_id"], **({"flags": r.get("review_flags")} if r["state"] != "DEAD" else
                                                                 {"dead_reason": r.get("reason")})}), flush=True)
            time.sleep(poll)
        print(json.dumps({"bot_done": n}), flush=True)
        return n


# ---- learning from the reviews ---------------------------------------------------------------------------
def learn(min_n=20, approve_rate=0.95, apply=False):
    """Per-flag outcomes -> a review-policy suggestion; reviewer edits -> a feedback set for fine-tuning."""
    rv = table("reviews")
    if not len(rv):
        print(json.dumps({"reviews": 0}))
        return {}
    req = rv[rv.type == "ReviewRequested"].copy()
    req["flags"] = req["flags"].map(lambda f: json.loads(f) if isinstance(f, str) else [])  # (df.flags is pandas' own)
    dec = rv[rv.type.isin(E.REVIEW_ACTIONS)].sort_values("ts").groupby(["request_id", "attempt"]).tail(1)
    j = req.merge(dec[["request_id", "attempt", "type", "ts", "reviewer"]].rename(columns={"type": "decision", "ts": "decided_ts"}),
                  on=["request_id", "attempt"], how="left")
    j["wait_s"] = j.decided_ts - j.ts
    rows = j.explode("flags")
    per_flag = {}
    for flag, g in rows.groupby("flags"):
        d = g.decision.fillna("pending").value_counts()
        decided = int(g.decision.notna().sum())
        per_flag[flag] = {"n": int(len(g)), "decided": decided, **{k: int(v) for k, v in d.items()},
                          "approve_rate": round(d.get("ReviewApproved", 0) / decided, 3) if decided else None,
                          "median_wait_s": round(float(g.wait_s.median()), 1) if decided else None}
    pol = M.load_policy()
    auto = sorted({f for f, s in per_flag.items() if f not in M.NEVER_AUTO and s["decided"] >= min_n
                   and (s["approve_rate"] or 0) >= approve_rate} | set(pol.get("auto_approve") or []))
    audit = per_flag.get("audit_sample")
    pct = float(pol.get("sample_pct") or 0)
    why = "unchanged"
    if audit and audit["decided"] >= min_n:  # audits that keep finding problems deserve more audits, and vice versa
        bad = 1 - (audit["approve_rate"] or 0)
        if bad > 0.2:
            pct, why = min(50.0, max(pct * 2, 1.0)), f"{bad:.0%} of audited drafts were changed or refused: audit more"
        elif bad < 0.05:
            pct, why = round(pct / 2, 2), f"only {bad:.0%} of audited drafts needed a change: audit less"
    suggestion = {**pol, "auto_approve": auto, "sample_pct": pct}
    # feedback set: what the model wrote vs what the reviewer accepted, joined to the study for a later fine-tune
    rep = table("reports")
    fb = pd.DataFrame()
    if len(rep) and "review" in rep:
        fb = rep[rep.review.isin(["approved", "edited"])][["request_id", "attempt", "subject", "split", "sample", "task",
                                                          "chat_idx", "model_draft", "draft", "review", "reviewer"]]
        os.makedirs(FEEDBACK, exist_ok=True)
        fb.to_parquet(f"{FEEDBACK}/reviewed_drafts.parquet", index=False)
    out = {"reviews": int(len(rv)), "requested": int(len(req)), "per_flag": per_flag,
           "policy_now": pol, "policy_suggested": suggestion, "sample_pct_change": why,
           "feedback_rows": {"edited": int((fb.review == "edited").sum()) if len(fb) else 0,
                             "approved": int((fb.review == "approved").sum()) if len(fb) else 0,
                             "path": f"{FEEDBACK}/reviewed_drafts.parquet" if len(fb) else None}}
    if apply:
        json.dump(suggestion, open(POLICY_PATH, "w"), indent=1)
        out["policy_written"] = POLICY_PATH + " (the orchestrator reads it at start: restart it to apply)"
    print(json.dumps(out, indent=1, default=str))
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    q = sub.add_parser("queue"); q.add_argument("--dead", action="store_true")
    s = sub.add_parser("show"); s.add_argument("request_id")
    for a in ACTIONS:
        p = sub.add_parser(a)
        p.add_argument("request_id"); p.add_argument("--reviewer", required=True); p.add_argument("--note")
        if a == "edit":
            p.add_argument("--draft", required=True)
        if a == "reject":
            p.add_argument("--reason", required=True)
    b = sub.add_parser("bot")
    b.add_argument("--idle", type=float, default=60); b.add_argument("--delay", type=float, default=2.0)
    b.add_argument("--no-dead", action="store_true"); b.add_argument("--name", default="sim-reviewer")
    lr = sub.add_parser("learn")
    lr.add_argument("--apply", action="store_true"); lr.add_argument("--min-n", type=int, default=20)
    args = ap.parse_args()

    if args.cmd == "queue":
        qd = queue(args.dead)
        cols = [c for c in ["request_id", "state", "attempt", "review_flags", "task", "draft", "stage", "reason", "n_requeues"] if c in qd]
        print(qd[cols].to_string(index=False, max_colwidth=60) if len(qd) else "queue empty")
    elif args.cmd == "show":
        row = status(args.request_id)
        if row is None:
            raise SystemExit("unknown study")
        print(json.dumps(row.to_dict(), indent=1, default=str))
        ev = table("events")
        if len(ev):
            ev = ev[ev.request_id == args.request_id].sort_values("ts")
            for r in ev.itertuples():
                print(f"  {r.ts:.2f}  a{r.attempt}  {r.type:20s} {r.producer:16s} {str(r.payload)[:100]}")
        pend = table("pending_drafts")
        if len(pend):
            for r in pend[pend.request_id == args.request_id].itertuples():
                print(f"  parked draft (attempt {r.attempt}): {r.draft}")
    elif args.cmd in ACTIONS:
        ev = publish(args.request_id, args.cmd, args.reviewer, draft=getattr(args, "draft", None),
                     reason=getattr(args, "reason", None), note=args.note)
        print(json.dumps(ev, indent=1))
    elif args.cmd == "bot":
        Bot(args.name).run(idle=args.idle, delay=args.delay, dead=not args.no_dead)
    elif args.cmd == "learn":
        learn(args.min_n, apply=args.apply)


if __name__ == "__main__":
    main()
