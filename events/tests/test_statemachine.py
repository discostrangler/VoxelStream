"""Unit tests for the lifecycle state machine (no Kafka, no Spark): python events/tests/test_statemachine.py"""
import os
import sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import envelope as E  # noqa: E402
import statemachine as M  # noqa: E402

STUDY = {"subject": 1, "split": "test", "sample": "sample000000001", "task": "coco-qa", "chat_idx": 0,
         "model_version": "mindllm-base"}


def ev(t, payload, attempt=0, cause="c", rid="r1", extra=""):
    return E.make(t, rid, payload, attempt=attempt, causation_id=None if t == "StudyUploaded" else cause,
                  producer="test", extra=extra)


def run(events, rid="r1"):
    st, outs = M.new_state(rid), []
    for e in events:
        st, o = M.step(st, e, now=1000.0)
        outs += o
    return st, outs


def types(outs, topic=None):
    return [(tp, e.get("type") or list(e)) for tp, _, e in outs if topic in (None, tp)]


up = ev("StudyUploaded", {**STUDY, "run_id": "t"})
val = ev("StudyValidated", {"checks": ["format"]})
start0 = ev("DraftStarted", {"worker": "w", "gpu": "dry"}, extra="w")
gen0 = ev("DraftGenerated", {"worker": "w", "gpu": "dry", "draft": "x", "gpu_seconds": .1, "batch_size": 1,
                             "model_version": "mindllm-base"}, extra="w")
stored = ev("DraftStored", {"table": "reports", "delta_version": 3})


def test_happy_path():
    st, outs = run([up, val, start0, gen0, stored])
    assert st["state"] == "COMPLETED", st
    assert types(outs) == [("study.events", "DraftRequested"), ("draft.jobs", "DraftRequested")]
    assert all(not E.check(e) for _, _, e in outs)


def test_validator_reemit_is_benign_and_requests_one_job():
    st, outs = run([up, val, val, start0])
    assert st["state"] == "GENERATING" and st["n_benign_repeats"] == 1
    assert len(types(outs, "draft.jobs")) == 1


def test_retry_then_success():
    f0 = ev("DraftFailed", {"worker": "w", "error_class": "generation_error", "retryable": True}, extra="w")
    s1 = ev("DraftStarted", {"worker": "w", "gpu": "dry"}, attempt=1, extra="w")
    g1 = ev("DraftGenerated", {**gen0["payload"]}, attempt=1, extra="w")
    st, outs = run([up, val, start0, f0, s1, g1, stored])
    assert st["state"] == "COMPLETED" and st["attempt"] == 1, st
    retry = [e for tp, _, e in outs if tp == "draft.retry.5s"]
    assert len(retry) == 1 and retry[0]["attempt"] == 1 and retry[0]["payload"]["not_before"] == 1005.0


def test_retries_exhausted_and_permanent():
    fs = [ev("DraftFailed", {"worker": "w", "error_class": "scan_file_missing", "retryable": True}, attempt=a, extra=str(a))
          for a in range(3)]
    ss = [ev("DraftStarted", {"worker": "w", "gpu": "dry"}, attempt=a, extra=str(a)) for a in range(3)]
    st, outs = run([up, val, ss[0], fs[0], ss[1], fs[1], ss[2], fs[2]])
    assert st["state"] == "DEAD"
    dead = [e for tp, _, e in outs if tp == "study.events" and e["type"] == "StudyDeadLettered"]
    assert dead[0]["payload"]["reason"] == "too_many_retries"
    assert [tp for tp, _, _ in outs].count("draft.retry.5s") == 1 and [tp for tp, _, _ in outs].count("draft.retry.30s") == 1
    perm = ev("DraftFailed", {"worker": "w", "error_class": "scan_checksum_mismatch", "retryable": False}, extra="p")
    st, outs = run([up, val, start0, perm])
    assert st["state"] == "DEAD" and outs[-1][2]["dead"]["payload"]["reason"] == "scan_checksum_mismatch"


def test_retry_that_fails_at_scan_fetch_is_not_stranded():
    # the worker reports DraftFailed before any DraftStarted when the scan file is missing, so the
    # failure of attempt 1 arrives while the study is still RETRY_WAIT (runs/events_scan_removed: 5 stuck)
    fs = [ev("DraftFailed", {"worker": "w", "error_class": "scan_file_missing", "retryable": True}, attempt=a, extra=str(a))
          for a in range(3)]
    st, _ = run([up, val, fs[0], fs[1]])
    assert st["state"] == "RETRY_WAIT" and st["attempt"] == 2, st
    st, outs = run([up, val, fs[0], fs[1], fs[2]])
    assert st["state"] == "DEAD" and st["n_benign_repeats"] == 0, st
    s2 = ev("DraftStarted", {"worker": "w", "gpu": "dry"}, attempt=2, extra="w")
    g2 = ev("DraftGenerated", {**gen0["payload"]}, attempt=2, extra="w")
    st, _ = run([up, val, fs[0], fs[1], s2, g2, stored])
    assert st["state"] == "COMPLETED" and st["attempt"] == 2, st
    stale = ev("DraftFailed", {"worker": "w", "error_class": "timeout", "retryable": True}, attempt=0, extra="late")
    st, _ = run([up, val, fs[0], stale])
    assert st["state"] == "RETRY_WAIT" and st["attempt"] == 1 and st["n_benign_repeats"] == 1, st


def test_duplicate_draft_is_counted_not_applied():
    g_again = ev("DraftGenerated", {**gen0["payload"], "worker": "w2"}, extra="w2")
    st, outs = run([up, val, start0, gen0, stored, g_again])
    assert st["state"] == "COMPLETED" and st["n_generated"] == 2 and st["n_benign_repeats"] == 1 and not outs[2:]


def test_illegal_transitions_go_to_dlq():
    st, outs = run([gen0], rid="r1")
    assert st["state"] == "NEW" and [tp for tp, _, _ in outs] == ["study.events", "study.dlq"]
    assert outs[0][2]["payload"]["reason"] == "unknown_study"
    rej = ev("StudyRejected", {"reason": "bad_format"})
    st, outs = run([up, rej, start0])
    assert st["state"] == "DEAD" and outs[-1][2]["rejection"]["payload"]["reason"] == "event_after_dead"


def test_envelope_check():
    assert E.check({"type": "Nope"})
    bad = dict(gen0, payload={"worker": "w"})
    assert any("payload.draft" in p for p in E.check(bad))
    assert not E.check(gen0)
    try:
        E.make("DraftGenerated", "r", {"worker": 1}, producer="x", causation_id="c")
        raise AssertionError("make() must refuse an invalid event")
    except ValueError:
        pass
    assert E.event_id("r", "T", 0) == E.event_id("r", "T", 0) != E.event_id("r", "T", 1)


# ---- human review ---------------------------------------------------------------------------------
AUDIT = {"sample_pct": 100.0, "flag_after_retry": False, "auto_approve": []}


def review(t, attempt=0, rid_="rv1", **p):
    payload = {"reviewer": "dr-a", "review_id": rid_, **p}
    return ev(t, payload, attempt=attempt, extra=rid_)


def with_policy(pol, fn):
    old = M.POLICY
    M.POLICY = pol
    try:
        return fn()
    finally:
        M.POLICY = old


def test_review_flags():
    st = M.new_state("r1")
    off = {"sample_pct": 0.0, "auto_approve": []}
    assert M.review_flags(st, "A giraffe in a field.", 0, off) == []
    assert M.review_flags(st, "   ", 0, off) == ["empty_draft"]
    assert M.review_flags(st, "a a a a a a a a b", 0, off) == ["repetitive_draft"]
    assert M.review_flags(st, "fine text", 0, AUDIT) == ["audit_sample"]
    assert M.review_flags(st, "fine text", 0, {**AUDIT, "auto_approve": ["audit_sample"]}) == []
    assert M.review_flags(st, "", 0, {**off, "auto_approve": ["empty_draft"]}) == ["empty_draft"]  # never auto
    st["base"] = 0
    assert M.review_flags(st, "fine", 1, {**off, "flag_after_retry": True}) == ["after_retry"]
    # the audit sample is a fixed fraction of request ids
    n = sum(bool(M.review_flags(M.new_state(f"q{i}"), "x", 0, {"sample_pct": 10.0})) for i in range(4000))
    assert 300 < n < 500, n


def test_flagged_draft_waits_for_review_then_approved():
    def go():
        st, outs = run([up, val, start0, gen0])
        assert st["state"] == "NEEDS_REVIEW" and st["review"] == "pending" and st["review_flags"] == ["audit_sample"], st
        rq = [e for _, _, e in outs if e.get("type") == "ReviewRequested"]
        assert len(rq) == 1 and rq[0]["payload"]["draft"] == "x" and rq[0]["causation_id"] == gen0["event_id"]
        early = ev("DraftStored", {"table": "reports", "delta_version": 1})
        st2, o2 = run([up, val, start0, gen0, early])
        assert st2["state"] == "NEEDS_REVIEW" and o2[-1][2]["rejection"]["payload"]["reason"] == "stored_while_needs_review"
        ok = review("ReviewApproved")
        st, outs = run([up, val, start0, gen0, ok, ok, stored])
        assert st["state"] == "COMPLETED" and st["review"] == "approved" and st["n_benign_repeats"] == 1, st
    with_policy(AUDIT, go)


def test_edit_and_reject():
    def go():
        st, _ = run([up, val, start0, gen0, review("ReviewEdited", draft="A dog on a beach."), stored])
        assert st["state"] == "COMPLETED" and st["review"] == "edited"
        st, outs = run([up, val, start0, gen0, review("ReviewRejected", reason="wrong_scan")])
        assert st["state"] == "DEAD" and st["review"] == "rejected"
        dead = [e for tp, _, e in outs if tp == "study.events" and e["type"] == "StudyDeadLettered"][0]
        assert dead["payload"]["stage"] == "review" and dead["payload"]["reason"] == "wrong_scan"
    with_policy(AUDIT, go)


def test_uploaded_scan_always_reviewed():
    upl = ev("StudyUploaded", {**STUDY, "split": "upload", "sample": "up0123456789ab", "run_id": "app"})
    st, outs = run([upl, val, start0, gen0])
    assert st["state"] == "NEEDS_REVIEW" and st["review_flags"] == ["uploaded_scan"], st
    pol = {"sample_pct": 0.0, "auto_approve": ["uploaded_scan"]}
    assert M.review_flags(st, "fine", 0, pol) == ["uploaded_scan"]           # a learned policy cannot switch it off
    assert M.review_flags(st, "fine", 0, {**pol, "review_uploads": False}) == []  # only the explicit setting can
    st, _ = run([up, val, start0, gen0, stored])
    assert st["state"] == "COMPLETED", st                                      # catalog studies unaffected


def test_review_without_pending_review_is_refused():
    st, outs = run([up, val, start0, gen0, review("ReviewApproved")])  # default policy: nothing flagged
    assert st["state"] == "GENERATED" and outs[-1][2]["rejection"]["payload"]["reason"] == "no_review_pending"
    def go():
        st, outs = run([up, val, start0, gen0, review("ReviewApproved", attempt=1)])
        assert st["state"] == "NEEDS_REVIEW"
        assert outs[-1][2]["rejection"]["payload"]["reason"] == "review_for_attempt_1_but_current_0"
    with_policy(AUDIT, go)


def test_requeue_from_review_ignores_the_discarded_draft():
    def go():
        rq = review("StudyRequeued", note="draft does not match the scan")
        st, outs = run([up, val, start0, gen0, rq])
        assert st["state"] == "QUEUED" and st["attempt"] == 1 and st["base"] == 1 and st["n_requeues"] == 1, st
        jobs = [e for tp, _, e in outs if tp == "draft.jobs"]
        assert len(jobs) == 2 and jobs[-1]["attempt"] == 1 and jobs[-1]["causation_id"] == rq["event_id"]
        late = ev("DraftGenerated", {**gen0["payload"], "worker": "late"}, extra="late")  # attempt 0 again
        st, _ = run([up, val, start0, gen0, rq, late])
        assert st["state"] == "QUEUED" and st["n_benign_repeats"] == 1, st
    with_policy(AUDIT, go)
    # the audit sample is drawn per request id, so the requeued draft (attempt 1) is reviewed again
    def go2():
        rq = review("StudyRequeued")
        s1 = ev("DraftStarted", {"worker": "w", "gpu": "dry"}, attempt=1, extra="w")
        g1 = ev("DraftGenerated", {**gen0["payload"]}, attempt=1, extra="w")
        st, _ = run([up, val, start0, gen0, rq, s1, g1, review("ReviewApproved", attempt=1, rid_="rv2"), stored])
        assert st["state"] == "COMPLETED" and st["attempt"] == 1, st
    with_policy(AUDIT, go2)


def test_redrive_dead_study_gets_a_fresh_retry_budget():
    fs = [ev("DraftFailed", {"worker": "w", "error_class": "timeout", "retryable": True}, attempt=a, extra=str(a))
          for a in range(6)]
    st, _ = run([up, val, fs[0], fs[1], fs[2]])
    assert st["state"] == "DEAD" and st["attempt"] == 2
    rq = review("StudyRequeued", attempt=2)
    st, outs = run([up, val, fs[0], fs[1], fs[2], rq, fs[3]])
    assert st["state"] == "RETRY_WAIT" and st["attempt"] == 4, st  # attempt 3 failed, 2 more allowed
    assert [e for tp, _, e in outs if tp == "draft.retry.5s"][-1]["attempt"] == 4
    st, _ = run([up, val, fs[0], fs[1], fs[2], rq, fs[3], fs[4], fs[5]])
    assert st["state"] == "DEAD" and st["attempt"] == 5
    # validate-stage deaths have no study to requeue; the requeue limit holds
    rej = ev("StudyRejected", {"reason": "bad_format"})
    st, outs = run([rej, review("StudyRequeued")])
    assert outs[-1][2]["rejection"]["payload"]["reason"] in ("unknown_study", "requeue_without_study")
    st = M.new_state("r1")
    for e in [up, val, fs[0], fs[1], fs[2]]:
        st, _ = M.step(st, e, now=1.0)
    st["n_requeues"] = E.MAX_REQUEUES
    st, o = M.step(st, rq, now=1.0)
    assert st["state"] == "DEAD" and o[-1][2]["rejection"]["payload"]["reason"] == "too_many_requeues"


def test_old_checkpointed_state_gets_review_fields():
    st = {k: v for k, v in M.new_state("r1").items() if k not in M.REVIEW_FIELDS}
    st, _ = M.step(st, up, now=1.0)
    assert st["base"] == 0 and st["review"] is None and "review" in M.state_record(st)


if __name__ == "__main__":
    n = 0
    for name, f in sorted(globals().items()):
        if name.startswith("test_"):
            f(); n += 1; print("ok", name)
    print(f"{n} tests passed")
