"""Accounting for the event-driven pipeline, from the Delta read models (no Spark needed).

For the requests in the replay log(s):
    outcome          COMPLETED -> report, DEAD -> dead:<reason>, NEEDS_REVIEW -> review_pending (waiting for a human),
                     anything else -> UNACCOUNTED (= silence)
    review           reviews requested / decided, reports by review (auto, approved, edited); every flagged draft
                     that reached reports must have been approved or edited, and an edited report must hold the edit
    duplicates       report rows per request (must be 1)
    wasted_gpu       DraftGenerated events beyond the first per request (re-done GPU work)
    skipped_jobs     DraftSkipped events (duplicate jobs the idempotency check caught)
    retries          DraftRetryScheduled events, and how many studies completed after a retry
    rejected         TransitionRejected events by reason, and rows in the dlq table
    causation        events whose causation_id points at an event that does not exist (must be 0)
    latency          upload -> stored, plus the time in each stage
PASS = no UNACCOUNTED, no duplicate report, no broken causation link, no study split across partitions,
                       no report row for a study the orchestrator never accepted (forged or refused drafts),
                       no flagged draft stored without a reviewer's decision, no edited report without the edit.

    python events/accounting.py --log runs/x/replay.jsonl [--wait 150] [--out acc.json]
"""
import argparse
import json
import os
import sys
import time

import pandas as pd
from deltalake import DeltaTable
from deltalake.exceptions import TableNotFoundError

LAKE = os.environ.get("NS_LAKE", os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "lake_events"))


def table(name):
    try:  # _delta_log/ exists a moment before the first commit does
        return DeltaTable(f"{LAKE}/{name}").to_pandas()
    except TableNotFoundError:
        return pd.DataFrame()


def q(s):
    s = pd.Series(s).dropna()
    return {k: round(float(s.quantile(v)), 3) for k, v in (("p50", .5), ("p95", .95), ("max", 1.0))} if len(s) else None


def review_summary(ev, rep, ids):
    """Review workflow checks, from the events table and the reports table."""
    rv = ev[ev.type.isin(["ReviewRequested", "ReviewApproved", "ReviewEdited", "ReviewRejected", "StudyRequeued"])] if len(ev) else ev
    out = {"requested": 0, "decisions": {}, "flags": {}, "reports_by_review": {}, "unreviewed_flagged_reports": 0,
           "edited_reports_without_edit": 0, "requeued_then_completed": 0}
    rm = rep[rep.request_id.isin(ids)] if len(rep) else rep
    if len(rm) and "review" in rm:
        out["reports_by_review"] = rm.review.fillna("auto").value_counts().to_dict()
    if not len(rv):
        return out
    rv = rv[rv.request_id.isin(ids)]
    out["requested"] = int((rv.type == "ReviewRequested").sum())
    out["decisions"] = rv[rv.type != "ReviewRequested"].type.value_counts().to_dict()
    pl = rv.payload.map(json.loads)
    flags = pd.Series([f for p, t in zip(pl, rv.type) if t == "ReviewRequested" for f in p.get("flags", [])])
    out["flags"] = flags.value_counts().to_dict() if len(flags) else {}
    key = lambda df: set(zip(df.request_id, df.attempt.astype(int)))  # noqa: E731
    asked = key(rv[rv.type == "ReviewRequested"])
    decided = key(rv[rv.type.isin(["ReviewApproved", "ReviewEdited"])])
    if len(rm):
        stored = set(zip(rm.request_id, rm.attempt.astype(int)))
        out["unreviewed_flagged_reports"] = len((stored & asked) - decided)
        edits = rv[rv.type == "ReviewEdited"].assign(text=pl[rv.type == "ReviewEdited"].map(lambda p: p["draft"]))
        last = edits.sort_values("ts").groupby(["request_id", "attempt"]).text.last()
        rmi = rm.set_index(["request_id", "attempt"])
        out["edited_reports_without_edit"] = int(sum(1 for k, t in last.items() if k in rmi.index and rmi.loc[[k]].draft.iloc[0] != t))
        req = set(rv[rv.type == "StudyRequeued"].request_id)
        out["requeued_then_completed"] = int(rm.request_id.isin(req).sum())
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--log", nargs="+", required=True)
    ap.add_argument("--wait", type=int, default=0)
    ap.add_argument("--out")
    args = ap.parse_args()
    sent = pd.concat([pd.read_json(p, lines=True) for p in args.log]).drop_duplicates("request_id")
    ids = set(sent.request_id)

    deadline = time.time() + args.wait
    while True:
        status = table("study_status")
        st = status[status.request_id.isin(ids)] if len(status) else status
        done = st[st.state.isin(["COMPLETED", "DEAD", "NEEDS_REVIEW"])] if len(st) else st
        if len(done) == len(ids) or time.time() > deadline:
            break
        time.sleep(5)
    time.sleep(5 if args.wait else 0)  # let the lake writer land the last events
    ev, rep, dead, dlq = table("events"), table("reports"), table("dead_letters"), table("dlq")
    status = table("study_status")
    st = status.set_index("request_id") if len(status) else pd.DataFrame()
    dl = dead.set_index("request_id") if len(dead) else pd.DataFrame()

    def outcome(rid):
        s = st.state.get(rid) if len(st) else None
        if s == "COMPLETED":
            return "report"
        if s == "DEAD":
            return "dead:" + (dl.reason.get(rid) if len(dl) and rid in dl.index else "?")
        if s == "NEEDS_REVIEW":
            return "review_pending"
        return "UNACCOUNTED" if s is None else f"UNACCOUNTED:{s}"

    sent["outcome"] = sent.request_id.map(outcome)
    mine = ev[ev.request_id.isin(ids)] if len(ev) else ev
    by = lambda t: mine[mine.type == t]  # noqa: E731
    gen_per = by("DraftGenerated").groupby("request_id").size()
    rep_m = rep[rep.request_id.isin(ids)] if len(rep) else rep
    known = set(ev.event_id) if len(ev) else set()
    caus = mine.causation_id.dropna() if len(mine) else pd.Series(dtype=str)  # forged test events are not ours
    broken = caus[~caus.str.startswith("uploads/") & ~caus.isin(known)]

    first = lambda t: by(t).groupby("request_id").ts.min()  # noqa: E731
    last = lambda t: by(t).groupby("request_id").ts.max()  # noqa: E731
    up, va, sta, ge, sto = first("StudyUploaded"), first("StudyValidated"), first("DraftStarted"), last("DraftGenerated"), first("DraftStored")
    retried_ok = ((st.state == "COMPLETED") & (st.attempt > 0) & st.index.isin(list(ids))).sum() if len(st) else 0
    rj = ev[ev.type == "TransitionRejected"] if len(ev) else ev
    summary = {
        "sent_unique": len(sent), "sent_by_kind": sent.kind.value_counts().to_dict(),
        "outcomes": sent.outcome.value_counts().to_dict(),
        "by_kind_and_outcome": sent.groupby(["kind", "outcome"]).size().rename("count").reset_index().to_dict("records"),
        "report_rows": int(len(rep_m)), "duplicate_report_rows": int(len(rep_m) - rep_m.request_id.nunique()) if len(rep_m) else 0,
        "draft_generated_events": int(gen_per.sum()), "wasted_gpu_generations": int((gen_per - 1).clip(lower=0).sum()),
        "draft_skipped_events": int(len(by("DraftSkipped"))), "draft_failed_events": int(len(by("DraftFailed"))),
        "retries_scheduled": int(len(by("DraftRetryScheduled"))), "completed_after_retry": int(retried_ok),
        "benign_repeats": int(st.n_benign_repeats.sum()) if len(st) else 0,
        "transition_rejected": rj.payload.map(lambda p: json.loads(p)["reason"]).value_counts().to_dict() if len(rj) else {},
        "dlq_rows": int(len(dlq)), "events_total": int(len(ev)), "events_by_type": ev.type.value_counts().to_dict() if len(ev) else {},
        "broken_causation_links": int(len(broken)),
        # one study's events must share a partition, or the orchestrator can apply them out of order
        "foreign_report_rows": int((~rep.request_id.isin(set(status.request_id) if len(status) else set())).sum()) if len(rep) else 0,
        "parked_drafts": int(len(table("pending_drafts"))),
        "studies_split_across_partitions": int((mine.groupby("request_id").partition.nunique() > 1).sum()) if len(mine) else 0,
        "latency_s": {"upload_to_stored": q(sto - up), "upload_to_validated": q(va - up), "validated_to_started": q(sta - va),
                      "started_to_generated": q(ge - sta), "generated_to_stored": q(sto - ge)},
    }
    summary["review"] = review_summary(ev, rep, ids)
    summary["PASS"] = (not any(o.startswith("UNACCOUNTED") for o in summary["outcomes"]) and summary["duplicate_report_rows"] == 0
                       and summary["broken_causation_links"] == 0 and summary["studies_split_across_partitions"] == 0
                       and summary["foreign_report_rows"] == 0 and summary["review"]["unreviewed_flagged_reports"] == 0
                       and summary["review"]["edited_reports_without_edit"] == 0)
    print(json.dumps(summary, indent=2, default=str))
    if args.out:
        json.dump(summary, open(args.out, "w"), indent=2, default=str)
    sys.exit(0 if summary["PASS"] else 1)


if __name__ == "__main__":
    main()
