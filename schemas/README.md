# Event schemas

One JSON Schema (draft 2020-12) per event type on Kafka. These files are generated from the single
catalog in [`../events/envelope.py`](../events/envelope.py), which is also what producers validate
against; do not edit them by hand.

Regenerate:

```bash
python events/envelope.py
```

| Schema | Producer | Emitted for |
|---|---|---|
| `StudyUploaded.v1.json` | uploader | a new study (scan + task) arrives |
| `StudyValidated.v1.json` | validator | schema, task, scan and item checks passed |
| `StudyRejected.v1.json` | validator | a study that fails validation |
| `StudyDeadLettered.v1.json` | orchestrator | a study that cannot finish after retries |
| `TransitionRejected.v1.json` | orchestrator | an illegal or duplicate event |
| `DraftRequested.v1.json` | orchestrator | a validated study is queued for a GPU |
| `DraftStarted.v1.json` | worker | a worker claims a batch |
| `DraftGenerated.v1.json` | worker | a draft was generated |
| `DraftFailed.v1.json` | worker | generation failed (retryable or permanent) |
| `DraftSkipped.v1.json` | worker | the study was already finished |
| `DraftRetryScheduled.v1.json` | orchestrator | backoff before the next attempt |
| `DraftStored.v1.json` | lake writer | the report is committed to Delta |
| `ReviewRequested.v1.json` | orchestrator | a draft is flagged for human review |
| `ReviewApproved.v1.json` | reviewer | a reviewer accepted the draft |
| `ReviewEdited.v1.json` | reviewer | a reviewer edited the draft |
| `ReviewRejected.v1.json` | reviewer | a reviewer rejected the draft |
| `StudyRequeued.v1.json` | reviewer | a study is sent back for another GPU attempt |
