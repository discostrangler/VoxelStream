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


if __name__ == "__main__":
    n = 0
    for name, f in sorted(globals().items()):
        if name.startswith("test_"):
            f(); n += 1; print("ok", name)
    print(f"{n} tests passed")
