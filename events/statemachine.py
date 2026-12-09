"""Study lifecycle state machine. Pure Python, no Spark: the orchestrator runs it per request_id.

    NEW ──StudyUploaded──► UPLOADED ──StudyValidated──► QUEUED ──DraftStarted──► GENERATING
     │                        └──StudyRejected──► DEAD                            │
     │                                                                            ├─DraftGenerated─► GENERATED ─DraftStored─► COMPLETED
     │                                       RETRY_WAIT ◄─DraftFailed(retryable, attempts left)─┤
     │                                           └──DraftStarted(next attempt)──► GENERATING    └─DraftFailed(otherwise)─► DEAD
     └── any worker / lake event for a study the orchestrator never saw ──► TransitionRejected (study.dlq)

Human review: a DraftGenerated whose draft trips a review flag (review_flags: empty or repetitive draft, a
random audit sample, ...) goes to NEEDS_REVIEW instead of GENERATED, with ReviewRequested. The lake writer
stores a draft only in GENERATED/COMPLETED, so a flagged draft stays parked until a reviewer decides:
    NEEDS_REVIEW ─ReviewApproved / ReviewEdited─► GENERATED ─DraftStored─► COMPLETED   (edited text is stored)
                 ─ReviewRejected──────────────► DEAD (stage "review")
    NEEDS_REVIEW or DEAD ─StudyRequeued─► QUEUED, next attempt, a fresh retry budget  (at most MAX_REQUEUES)
A requeued study ignores drafts of the attempts before it. A repeated review (same review_id) is benign.

Benign repeats (a re-sent upload, a validator that re-emits after a restart, a draft delivered twice,
a stale job a worker skipped) change nothing and are counted. Anything else that does not fit the
current state is rejected to the DLQ with the reason, never silently applied.

step(state, event) -> (state, outputs); outputs are (topic, key, event_dict) to publish.
"""
import hashlib
import json
import os
import time

import envelope as E

TERMINAL = {"COMPLETED", "DEAD"}
SELF = {"DraftRequested", "DraftRetryScheduled", "StudyDeadLettered", "TransitionRejected", "ReviewRequested"}  # our own echoes
BACKOFF = sorted(E.RETRY_TOPICS)  # delay (s) before attempt 1, attempt 2, ...
NEVER_AUTO = {"empty_draft", "uploaded_scan"}     # flags a learned policy may not switch off


def load_policy():
    """Review policy: $NS_REVIEW_POLICY (JSON, e.g. written by `review.py learn --apply`), else defaults.
        sample_pct        % of drafts sent to review at random (audit); $NS_REVIEW_SAMPLE_PCT overrides
        flag_after_retry  also review drafts that needed a retry
        auto_approve      flags whose drafts reviewers (nearly) always approved: no longer sent to review
        review_uploads    every draft of a scan uploaded through the review app goes to review (default on)"""
    pol = {"sample_pct": 0.0, "flag_after_retry": False, "auto_approve": [], "review_uploads": True}
    path = os.environ.get("NS_REVIEW_POLICY")
    if path and os.path.exists(path):
        pol.update(json.load(open(path)))
    if os.environ.get("NS_REVIEW_SAMPLE_PCT"):
        pol["sample_pct"] = float(os.environ["NS_REVIEW_SAMPLE_PCT"])
    return pol


POLICY = load_policy()


def review_flags(st, draft, attempt, policy=None):
    """Why this draft needs a human, in order of severity ([] = store it straight away)."""
    pol = POLICY if policy is None else policy
    words = draft.lower().split()
    flags = []
    if not words:
        flags.append("empty_draft")
    elif len(words) >= 8 and len(set(words)) / len(words) < 0.4:
        flags.append("repetitive_draft")
    if pol.get("review_uploads", True) and (st.get("study") or {}).get("split") == "upload":
        flags.append("uploaded_scan")  # a scan from outside the catalog: no answer key, a clinician signs off
    if pol.get("flag_after_retry") and attempt > st.get("base", 0):
        flags.append("after_retry")
    pct = float(pol.get("sample_pct") or 0)
    if pct > 0 and int(hashlib.sha256(st["request_id"].encode()).hexdigest()[:8], 16) % 10000 < pct * 100:
        flags.append("audit_sample")
    skip = set(pol.get("auto_approve") or []) - NEVER_AUTO
    return [f for f in flags if f not in skip]


def new_state(request_id):
    return {"request_id": request_id, "state": "NEW", "attempt": 0, "seq": 0, "study": None,
            "worker": None, "last_event_id": None, "last_type": None, "updated_ts": 0.0,
            "n_generated": 0, "n_benign_repeats": 0, "n_rejected": 0, "first_ts": None,
            **{k: list(v) if isinstance(v, list) else v for k, v in REVIEW_FIELDS.items()}}


REVIEW_FIELDS = {"base": 0, "review": None, "review_flags": [], "n_requeues": 0, "last_review_id": None}


def _emit(st, type_, payload, *, attempt, cause, extra="", now):
    return E.make(type_, st["request_id"], payload, attempt=attempt, causation_id=cause,
                  producer="orchestrator", extra=extra, ts=now)


def _reject(st, ev, reason, now):
    st["n_rejected"] += 1
    rj = _emit(st, "TransitionRejected", {"rejected_event_id": ev.get("event_id", "?"), "rejected_type": str(ev.get("type")),
                                          "from_state": st["state"], "reason": reason},
               attempt=int(ev.get("attempt") or 0), cause=ev.get("event_id") or "unknown", extra=ev.get("event_id", ""), now=now)
    return [(E.TOPIC_EVENTS, st["request_id"], rj), (E.TOPIC_DLQ, st["request_id"], {"rejection": rj, "event": ev})]


def _dead(st, cause, stage, reason, detail, now, attempt):
    st["state"] = "DEAD"
    d = _emit(st, "StudyDeadLettered", {"stage": stage, "reason": reason, "detail": (detail or "")[:500]},
              attempt=attempt, cause=cause, now=now)
    return [(E.TOPIC_EVENTS, st["request_id"], d), (E.TOPIC_DLQ, st["request_id"], {"dead": d})]


def _request(st, attempt, cause, now, not_before=None):
    p = dict(st["study"])
    if not_before is not None:
        p["not_before"] = not_before
    return _emit(st, "DraftRequested", p, attempt=attempt, cause=cause, now=now)


def step(st, ev, now=None):
    now = time.time() if now is None else now
    for k, v in REVIEW_FIELDS.items():  # states checkpointed before the review workflow existed
        st.setdefault(k, list(v) if isinstance(v, list) else v)
    t, s, a = ev["type"], st["state"], int(ev.get("attempt") or 0)
    out = []
    benign = False

    if t in SELF or t == "DraftSkipped":
        return st, []                                        # our own echoes / informational
    if t == "StudyUploaded":
        if s == "NEW":
            st["state"], st["study"] = "UPLOADED", {k: ev["payload"][k] for k in E.STUDY}
            st["first_ts"] = ev["ts"]
        else:
            benign = True
    elif t == "StudyValidated":
        if s in ("NEW", "UPLOADED") and st["study"] is not None:
            st["state"], st["attempt"] = "QUEUED", 0
            req = _request(st, 0, ev["event_id"], now)
            out += [(E.TOPIC_EVENTS, st["request_id"], req), (E.TOPIC_JOBS, st["request_id"], req)]
        elif s == "NEW":
            return st, _reject(st, ev, "validated_before_upload", now)
        else:
            benign = True                                     # validator re-emitted after a restart
    elif t == "StudyRejected":
        if s in ("NEW", "UPLOADED"):
            out += _dead(st, ev["event_id"], "validate", ev["payload"]["reason"], ev["payload"].get("detail"), now, a)
        else:
            benign = True
    elif s == "NEW":
        return st, _reject(st, ev, "unknown_study", now)     # worker or lake event for a study never uploaded
    elif t in E.REVIEW_ACTIONS:
        rv = ev["payload"]["review_id"]
        if rv == st["last_review_id"]:
            benign = True                                     # the same decision delivered twice
        elif s not in (("NEEDS_REVIEW", "DEAD") if t == "StudyRequeued" else ("NEEDS_REVIEW",)):
            return st, _reject(st, ev, "no_review_pending", now)
        elif a != st["attempt"]:
            return st, _reject(st, ev, f"review_for_attempt_{a}_but_current_{st['attempt']}", now)
        elif t == "StudyRequeued":
            if st["study"] is None:
                return st, _reject(st, ev, "requeue_without_study", now)
            if st["n_requeues"] >= E.MAX_REQUEUES:
                return st, _reject(st, ev, "too_many_requeues", now)
            na = st["attempt"] + 1
            st.update(state="QUEUED", attempt=na, base=na, review="requeued", review_flags=[], last_review_id=rv,
                      n_requeues=st["n_requeues"] + 1)
            req = _request(st, na, ev["event_id"], now)
            out += [(E.TOPIC_EVENTS, st["request_id"], req), (E.TOPIC_JOBS, st["request_id"], req)]
        elif t == "ReviewRejected":
            st.update(review="rejected", last_review_id=rv)
            out += _dead(st, ev["event_id"], "review", ev["payload"]["reason"], ev["payload"].get("note"), now, a)
        else:
            st.update(state="GENERATED", review="edited" if t == "ReviewEdited" else "approved", last_review_id=rv)
    elif s == "DEAD":
        return st, _reject(st, ev, "event_after_dead", now)
    elif t == "DraftStarted":
        if s in ("QUEUED", "RETRY_WAIT") and a == st["attempt"]:
            st["state"], st["worker"] = "GENERATING", ev["payload"]["worker"]
        elif s in ("GENERATING", "GENERATED", "NEEDS_REVIEW", "COMPLETED") or a < st["attempt"]:
            benign = True                                     # duplicate job delivery
        else:
            return st, _reject(st, ev, f"started_attempt_{a}_but_expected_{st['attempt']}", now)
    elif t == "DraftGenerated":
        st["n_generated"] += 1
        if s in ("QUEUED", "GENERATING", "RETRY_WAIT") and a >= st["base"]:
            st["worker"], st["attempt"] = ev["payload"]["worker"], a
            flags = review_flags(st, ev["payload"]["draft"], a)
            if flags:
                st.update(state="NEEDS_REVIEW", review="pending", review_flags=flags)
                rq = _emit(st, "ReviewRequested", {"reason": flags[0], "flags": flags, "draft": ev["payload"]["draft"][:2000]},
                           attempt=a, cause=ev["event_id"], now=now)
                out.append((E.TOPIC_EVENTS, st["request_id"], rq))
            else:
                st["state"] = "GENERATED"
        else:
            benign = True                                     # second draft for a finished study (wasted GPU),
                                                              # or a draft of an attempt a reviewer discarded
    elif t == "DraftFailed":
        # RETRY_WAIT too: a retry that fails at the scan fetch reports DraftFailed without a DraftStarted
        if s in ("QUEUED", "GENERATING", "RETRY_WAIT") and a == st["attempt"]:
            p = ev["payload"]
            if p["retryable"] and a - st["base"] + 1 < E.MAX_ATTEMPTS:
                delay = BACKOFF[min(a - st["base"], len(BACKOFF) - 1)]
                nb = now + delay
                st["state"], st["attempt"] = "RETRY_WAIT", a + 1
                sch = _emit(st, "DraftRetryScheduled", {"next_attempt": a + 1, "delay_s": float(delay), "not_before": nb,
                                                         "last_error": p.get("error", p["error_class"])[:300]},
                            attempt=a, cause=ev["event_id"], now=now)
                req = _request(st, a + 1, sch["event_id"], now, not_before=nb)
                out += [(E.TOPIC_EVENTS, st["request_id"], sch), (E.TOPIC_EVENTS, st["request_id"], req),
                        (E.RETRY_TOPICS[delay], st["request_id"], req)]
            else:
                reason = p["error_class"] if not p["retryable"] else "too_many_retries"
                out += _dead(st, ev["event_id"], "generate", reason, p.get("error"), now, a)
        else:
            benign = True                                     # stale failure of an attempt already superseded
    elif t == "DraftStored":
        if s == "GENERATED":
            st["state"] = "COMPLETED"
        elif s == "COMPLETED":
            benign = True
        else:
            return st, _reject(st, ev, f"stored_while_{s.lower()}", now)
    else:
        return st, _reject(st, ev, "unhandled_type", now)

    if benign:
        st["n_benign_repeats"] += 1
    st["seq"] += 1
    st["last_event_id"], st["last_type"], st["updated_ts"] = ev["event_id"], t, now
    return st, out


def state_record(st):
    """What goes on the compacted study.state topic (and into the study_status Delta table)."""
    keep = ["request_id", "state", "attempt", "seq", "worker", "last_event_id", "last_type", "updated_ts",
            "n_generated", "n_benign_repeats", "n_rejected", "first_ts", "review", "review_flags", "n_requeues"]
    return {k: st[k] for k in keep}
