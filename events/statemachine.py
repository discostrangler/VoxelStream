"""Study lifecycle state machine. Pure Python, no Spark: the orchestrator runs it per request_id.

    NEW ──StudyUploaded──► UPLOADED ──StudyValidated──► QUEUED ──DraftStarted──► GENERATING
     │                        └──StudyRejected──► DEAD                            │
     │                                                                            ├─DraftGenerated─► GENERATED ─DraftStored─► COMPLETED
     │                                       RETRY_WAIT ◄─DraftFailed(retryable, attempts left)─┤
     │                                           └──DraftStarted(next attempt)──► GENERATING    └─DraftFailed(otherwise)─► DEAD
     └── any worker / lake event for a study the orchestrator never saw ──► TransitionRejected (study.dlq)

Benign repeats (a re-sent upload, a validator that re-emits after a restart, a draft delivered twice,
a stale job a worker skipped) change nothing and are counted. Anything else that does not fit the
current state is rejected to the DLQ with the reason, never silently applied.

step(state, event) -> (state, outputs); outputs are (topic, key, event_dict) to publish.
"""
import time

import envelope as E

TERMINAL = {"COMPLETED", "DEAD"}
SELF = {"DraftRequested", "DraftRetryScheduled", "StudyDeadLettered", "TransitionRejected"}  # our own echoes
BACKOFF = sorted(E.RETRY_TOPICS)  # delay (s) before attempt 1, attempt 2, ...


def new_state(request_id):
    return {"request_id": request_id, "state": "NEW", "attempt": 0, "seq": 0, "study": None,
            "worker": None, "last_event_id": None, "last_type": None, "updated_ts": 0.0,
            "n_generated": 0, "n_benign_repeats": 0, "n_rejected": 0, "first_ts": None}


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
    elif s == "DEAD":
        return st, _reject(st, ev, "event_after_dead", now)
    elif t == "DraftStarted":
        if s in ("QUEUED", "RETRY_WAIT") and a == st["attempt"]:
            st["state"], st["worker"] = "GENERATING", ev["payload"]["worker"]
        elif s in ("GENERATING", "GENERATED", "COMPLETED") or a < st["attempt"]:
            benign = True                                     # duplicate job delivery
        else:
            return st, _reject(st, ev, f"started_attempt_{a}_but_expected_{st['attempt']}", now)
    elif t == "DraftGenerated":
        st["n_generated"] += 1
        if s in ("QUEUED", "GENERATING", "RETRY_WAIT"):
            st["state"], st["worker"], st["attempt"] = "GENERATED", ev["payload"]["worker"], a
        else:
            benign = True                                     # second draft for a finished study (wasted GPU)
    elif t == "DraftFailed":
        # RETRY_WAIT too: a retry that fails at the scan fetch reports DraftFailed without a DraftStarted
        if s in ("QUEUED", "GENERATING", "RETRY_WAIT") and a == st["attempt"]:
            p = ev["payload"]
            if p["retryable"] and a + 1 < E.MAX_ATTEMPTS:
                delay = BACKOFF[min(a, len(BACKOFF) - 1)]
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
            "n_generated", "n_benign_repeats", "n_rejected", "first_ts"]
    return {k: st[k] for k in keep}
