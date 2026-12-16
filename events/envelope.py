"""NeuroStream event model (Phase 1): one envelope for every event, one catalog of event types.

Envelope (CloudEvents-like), JSON on the wire, Kafka key = request_id:
    event_id        deterministic for system-emitted events, so a re-emitted event dedups downstream
    type            one of CATALOG
    schema_version  payload schema version (1)
    request_id      correlation id: every event of one study shares it, so they share a partition
    causation_id    event_id of the event that caused this one (null only for StudyUploaded)
    attempt         generation attempt this event belongs to (0 before any draft is tried)
    producer        which component emitted it (validator, orchestrator, gpu-a, lake-writer, ...)
    ts              event time, seconds since epoch (producer clock)
    payload         type-specific body, checked against CATALOG[type]

Topics:
    uploads             raw hospital uploads (untrusted wire format, not envelopes)
    study.events        the event log: every domain event of every study, keyed by request_id
    draft.jobs          commands for GPU workers (DraftRequested envelopes)
    draft.retry.5s      DraftRequested held back until payload.not_before, then relayed to draft.jobs
    draft.retry.30s     same, longer backoff
    study.state         compacted: latest lifecycle state per request_id (written by the orchestrator)
    study.dlq           events the orchestrator refused (bad envelope, illegal transition) + dead studies
Reviewers (events/review.py) publish their decisions to study.events like any other producer.
"""
import hashlib
import json
import time

SCHEMA_VERSION = 1
TOPIC_UPLOADS = "uploads"
TOPIC_EVENTS = "study.events"
TOPIC_JOBS = "draft.jobs"
RETRY_TOPICS = {5: "draft.retry.5s", 30: "draft.retry.30s"}   # backoff after attempt 0 fails, then attempt 1
TOPIC_STATE = "study.state"
TOPIC_DLQ = "study.dlq"
MAX_ATTEMPTS = 3

S, I, N, B, O, A = "string", "integer", "number", "boolean", "object", "array"
STUDY = {"subject": I, "split": S, "sample": S, "task": S, "chat_idx": I, "model_version": S}

# type -> (producer kind, required payload fields with JSON types, optional payload fields)
CATALOG = {
    "StudyUploaded":       ("validator", {**STUDY, "run_id": S}, {"priority": S}),
    "StudyValidated":      ("validator", {"checks": A}, {}),
    "StudyRejected":       ("validator", {"reason": S}, {"detail": S}),
    "DraftRequested":      ("orchestrator", {**STUDY}, {"not_before": N, "priority": S}),
    "DraftStarted":        ("worker", {"worker": S, "gpu": S}, {"batch_size": I}),
    "DraftGenerated":      ("worker", {"worker": S, "gpu": S, "draft": S, "gpu_seconds": N, "batch_size": I,
                                       "model_version": S}, {"started_ts": N, **STUDY}),
    "DraftFailed":         ("worker", {"worker": S, "error_class": S, "retryable": B}, {"error": S}),
    "DraftSkipped":        ("worker", {"worker": S, "reason": S}, {"seen_state": S}),
    "DraftRetryScheduled": ("orchestrator", {"next_attempt": I, "delay_s": N, "not_before": N}, {"last_error": S}),
    "DraftStored":         ("lake-writer", {"table": S, "delta_version": I}, {}),
    "StudyDeadLettered":   ("orchestrator", {"stage": S, "reason": S}, {"detail": S}),
    "TransitionRejected":  ("orchestrator", {"rejected_event_id": S, "rejected_type": S, "from_state": S,
                                             "reason": S}, {}),
    # human review (events/review.py): a flagged draft waits in NEEDS_REVIEW; a reviewer approves it, edits it,
    # rejects it, or sends the study back to the GPU (also allowed for a dead study: redrive)
    "ReviewRequested":     ("orchestrator", {"reason": S, "flags": A}, {"draft": S}),
    "ReviewApproved":      ("reviewer", {"reviewer": S, "review_id": S}, {"note": S}),
    "ReviewEdited":        ("reviewer", {"reviewer": S, "review_id": S, "draft": S}, {"note": S}),
    "ReviewRejected":      ("reviewer", {"reviewer": S, "review_id": S, "reason": S}, {"note": S}),
    "StudyRequeued":       ("reviewer", {"reviewer": S, "review_id": S}, {"note": S}),
}
REVIEW_ACTIONS = ("ReviewApproved", "ReviewEdited", "ReviewRejected", "StudyRequeued")
MAX_REQUEUES = 3
ENVELOPE = {"event_id": S, "type": S, "schema_version": I, "request_id": S, "attempt": I, "producer": S, "ts": N}
PY = {S: str, I: int, N: (int, float), B: bool, O: dict, A: list}

# Worker errors: transient ones are retried with backoff, permanent ones end the study at once.
RETRYABLE = {"scan_file_missing", "cuda_oom", "generation_error", "timeout"}
PERMANENT = {"scan_not_in_manifest", "scan_checksum_mismatch", "bad_job"}


def event_id(request_id, type_, attempt, extra=""):
    """Same inputs -> same id, so a component that re-emits after a crash produces a duplicate, not a new fact."""
    return hashlib.sha256(f"{request_id}|{type_}|{attempt}|{extra}".encode()).hexdigest()[:32]


def make(type_, request_id, payload, *, attempt=0, causation_id=None, producer, extra="", ts=None):
    ev = {"event_id": event_id(request_id, type_, attempt, extra), "type": type_, "schema_version": SCHEMA_VERSION,
          "request_id": request_id, "causation_id": causation_id, "attempt": int(attempt), "producer": producer,
          "ts": time.time() if ts is None else ts, "payload": payload}
    problems = check(ev)
    if problems:
        raise ValueError(f"refusing to emit invalid {type_}: {problems}")
    return ev


def _typed(v, t):
    return isinstance(v, PY[t]) and not (t in (I, N) and isinstance(v, bool))


def check(ev):
    """Return a list of problems (empty = valid). Same rules on every producer and in the orchestrator."""
    if not isinstance(ev, dict):
        return ["not an object"]
    out = [f"envelope.{k} missing or not {t}" for k, t in ENVELOPE.items() if not _typed(ev.get(k), t)]
    if ev.get("type") not in CATALOG:
        return out + [f"unknown type {ev.get('type')!r}"]
    if ev.get("schema_version") != SCHEMA_VERSION:
        out.append(f"unsupported schema_version {ev.get('schema_version')!r}")
    if ev["type"] != "StudyUploaded" and not isinstance(ev.get("causation_id"), str):
        out.append("causation_id missing")
    p = ev.get("payload")
    if not isinstance(p, dict):
        return out + ["payload not an object"]
    _, req, opt = CATALOG[ev["type"]]
    out += [f"payload.{k} missing or not {t}" for k, t in req.items() if not _typed(p.get(k), t)]
    out += [f"payload.{k} not {t}" for k, t in opt.items() if p.get(k) is not None and not _typed(p[k], t)]
    return out


def dumps(ev):
    return json.dumps(ev, separators=(",", ":"))


def catalog_doc():
    """The catalog as JSON Schema documents (written to schemas/ for the report and other teams)."""
    js = {S: "string", I: "integer", N: "number", B: "boolean", O: "object", A: "array"}
    docs = {}
    for t, (who, req, opt) in CATALOG.items():
        docs[t] = {"$schema": "https://json-schema.org/draft/2020-12/schema", "title": t, "x-producer": who,
                   "x-schema-version": SCHEMA_VERSION, "type": "object",
                   "required": sorted(req), "properties": {k: {"type": js[v]} for k, v in {**req, **opt}.items()}}
    return docs


if __name__ == "__main__":
    import os
    d = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "schemas")
    os.makedirs(d, exist_ok=True)
    for t, doc in catalog_doc().items():
        json.dump(doc, open(f"{d}/{t}.v{SCHEMA_VERSION}.json", "w"), indent=2)
    print(f"wrote {len(CATALOG)} schemas to {d}")
