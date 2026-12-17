# VoxelStream: A Streaming Proof of Concept for fMRI-to-Text Generation

**Anushk Pandey, Akshat Mishra, Dipesh Kumar, Shashwat Saket, Shashwat Roy**

New York University

*NYU Big Data Final Project, Fall 2026*

**Code:** [GitHub repository](https://github.com/discostrangler/NeuroStream) · **Slides:** [Presentation](https://docs.google.com/presentation/d/16INkdIsdDyIUNQEsfbAhvMyKlZxK4Z6u8zJyW9mR96I/edit?usp=sharing)

---

## Abstract

Decoding functional magnetic resonance imaging (fMRI) signals into text has advanced rapidly, but most systems are evaluated offline: a model is given a fixed set of trials, and quality is measured after the fact. A continuous system is different. Scans arrive asynchronously, requests carry different tasks and prompts, GPU work is long and bursty, and every request must end in a report, a dead letter, or a pending review. We present **VoxelStream**, a research prototype: a pipeline that can be used to generate text drafts for radiologists from a single-trial fMRI scan and a task prompt. It is a systems proof of concept: all experiments use offline NSD replays on a cluster, not patient data or a clinical workflow. VoxelStream uses Apache Kafka as a durable, partitioned event log; Spark Structured Streaming for validation and per-study orchestration; batched inference on MindLLM (an fMRI encoder followed by a Vicuna-7B Large Language Model); and Delta Lake for auditable read models. A deterministic event envelope, partitioning and causation links preserve per-study order; idempotent workers and an idempotent lake writer produce exactly one report per study; and an accounting gate verifies that every request ends as a report, a dead letter, or a pending human review. We evaluate our pipeline on the Natural Scenes Dataset (8 subjects, 21,118 single-trial scans, 64,351 servable requests over four tasks). Our architecture's batching raises model throughput from 7.2 to 64.2 drafts/s and end-to-end throughput from 6.5 to 32.8 reports/s on one H100. A second H100 brings sustained throughput to about 94 reports/s. Across 21 benchmark runs, the pipeline stored 83,696 drafts with zero duplicate report rows. Median upload-to-report latency is about 20 s at capacity, with p95 latency below 30 s. We compared the full pipeline with the standalone model: it reproduces the model's output on every parity draft. Additionally, we tried artificially injecting faults into the pipeline and our architecture passes six fault-injection scenarios. We report the design, its operational behavior, and the lessons for prototyping streaming systems for large brain-decoding models.

**Keywords:** fMRI-to-text, research prototype, proof of concept, streaming systems, Apache Kafka, Spark Structured Streaming, Delta Lake, GPU batching, fault tolerance.

---

## 1. Introduction

Decoding brain activity into language is a longstanding goal in neuroscience and brain–computer interfaces. Recent work has made substantial progress by pairing an fMRI encoder with a large language model: MindLLM, for example, maps voxel activity to an embedding that conditions an off-the-shelf LLM, and is trained to generalize across subjects and tasks [1]. The Natural Scenes Dataset (NSD) provides the scale needed to study such models: eight subjects, tens of thousands of single-trial scans, and rich image-level annotations [2]. Reported results, however, are almost always produced by an offline pipeline: load a checkpoint, iterate over a fixed test set, generate captions, and compute metrics.

A continuous system is different. A scan is uploaded when it is acquired, not when a batch job starts. A request may ask for a caption or a question answer. The same scan may be paired with several prompts. Generation takes hundreds of milliseconds to seconds per item and competes with other requests for a GPU. Components fail independently: a worker is killed, a Spark job restarts, a scan file is temporarily unavailable, or a malformed event arrives. Operators need an audit trail and a guarantee that no request silently disappears. A human-in-the-loop review step is also useful: a draft can be parked for inspection before it is treated as final.

This paper describes **VoxelStream**, the as-built prototype behind our final project. It asks a systems question: *what does it take to run an fMRI-to-text model continuously, reproducibly and verifiably?* We evaluate it as a systems proof of concept on offline NSD replays. The system treats every step as an event on Kafka, keeps one state machine per study in Spark's state store, sends generation jobs to idempotent GPU workers, and materializes reports and audit tables in Delta Lake.

Our contributions are:

1. **An event model for studies:** A single JSON envelope, 17 event types, deterministic event IDs, `request_id` as the Kafka key, and explicit causation links. All events of a study share a partition and arrive in order, which lets the orchestrator apply them deterministically after a restart.
2. **Stateful orchestration with an explicit lifecycle.** A per-study state machine runs inside `applyInPandasWithState`: `NEW → UPLOADED → QUEUED → GENERATING → GENERATED → COMPLETED`, with `RETRY_WAIT`, `NEEDS_REVIEW` and `DEAD`. Retries have bounded backoff; illegal or duplicate events are refused to a dead-letter queue rather than applied.
3. **Subject-aware batched GPU inference.** MindLLM's fMRI encoder expects one subject per pass, and its single-item `generate()` loops one item at a time. The system uses a left-padded batched generation path and group work by subject so that a single `lm.generate` call serves a batch.
4. **Exactly-one-report semantics without distributed transactions.** Workers commit Kafka offsets only after publishing, the orchestrator decides acceptance, and the lake writer MERGEs on `request_id`. A draft delivered twice increments a delivery counter instead of adding a row. An accounting gate checks the end-to-end invariant over the Delta tables.
5. **An empirical study on real hardware.** On one and two H100 GPUs we measure batching, end-to-end capacity, load behavior, burst draining, fault recovery, output parity and scan dependence.

The rest of the paper is organized as follows. Section 2 reviews fMRI-to-text and streaming data systems. Section 3 describes the architecture. Section 4 covers implementation details. Section 5 evaluates the system. Section 6 discusses lessons and Section 7 states limitations. Section 8 concludes.

---

## 2. Background and Related Work

### 2.1 fMRI-to-text decoding

Early decoding work established that fMRI activity contains enough information to identify or reconstruct viewed stimuli [8]. More recent work moves from classification to open-ended language. MindLLM [1] combines a subject-agnostic fMRI encoder with an off-the-shelf LLM (Vicuna-7B [3]) and introduces Brain Instruction Tuning to handle multiple tasks. The encoder uses a neuroscience-informed attention mechanism that accommodates subjects with different voxel layouts, and the model is evaluated on captioning and question-answering benchmarks derived from NSD [2], including COCO captioning and VQA [9], [10] and knowledge-based QA [11], [12].

Two properties of this setting matter for systems design. First, the model is large: a 7B-parameter LLM plus an fMRI encoder. Second, the encoder is subject-aware at inference time: a batch that mixes subjects must be split before the encoder pass. These properties shape batching, memory use and scheduling. The model's quality is usually reported as a corpus-level metric such as CIDEr, METEOR, ROUGE-L or SPICE for captions, and accuracy for question answering [13–16]. We use the same metrics, but our focus is the path from an upload to a stored, reviewable report.

### 2.2 Streaming data systems

Kafka is a partitioned, replicated log: producers append records to topics, consumers read at their own offsets, and the log decouples production from consumption [5]. Spark Structured Streaming provides a checkpointed execution model over continuous data, including stateful operators [6], [7]. Delta Lake adds ACID transactions and MERGE operations on top of object storage or a shared filesystem [4]. Together, these systems provide the primitives for a durable event-driven pipeline.

Classical exactly-once designs rely on idempotent writes, transactional sinks or deduplication keys. Our setting is deliberately heterogeneous: Python producers, Spark jobs, a GPU worker and a Delta writer. Rather than require one transaction protocol across all of them, VoxelStream makes every step idempotent and verifies the end-to-end invariant after the fact. This is closer in spirit to event sourcing and CQRS: the event log is the source of truth, and the Delta tables are materialized views that can be rebuilt.

Model-serving systems such as Triton or Ray Serve address batching, model placement and request routing, but they generally assume a request/response API and do not provide a study-level lifecycle, a human review state or a cross-component accounting guarantee. VoxelStream is complementary: it uses a GPU worker for inference, but wraps it in an event-driven control plane that owns retries, dead letter queues and auditability.

---

## 3. System Design

### 3.1 Requirements and overview

VoxelStream must satisfy five requirements:

- **Correctness:** every uploaded request ends as exactly one report, one explicit dead letter, or a pending review
- **Order:** events belonging to one study are applied in order, including after a restart.
- **Throughput and latency:** a single GPU should serve tens of reports per second, with median latency around 20 s at capacity.
- **Fault tolerance:** workers, Spark jobs and scan storage can fail independently; the system must recover without operator intervention.
- **Auditability and review:** every state change is an event; a draft can be parked for human review and the decision is recorded.

Figure 1 shows the architecture. A replay producer reads historical NSD trials and publishes raw uploads. A Spark validator checks each upload and emits domain events. The event log is the backbone: the orchestrator consumes it, runs the per-study state machine, and emits commands and state snapshots. GPU workers consume generation jobs, run MindLLM, and publish outcome events. A Spark lake writer materializes Delta read models and publishes `DraftStored`, which completes a study. A review app and an accounting gate sit on top of the read models.

![Figure 1](figures/fig1_system_architecture.png)

*Figure 1. VoxelStream architecture. Blue boxes are Kafka topics, orange boxes are Spark Structured Streaming jobs, green is the GPU worker, and gray boxes are storage or consumers. All events of a study share the `request_id` key, so they share a partition. The lake writer materializes the Delta read models; the accounting gate checks the end-to-end invariant.*

### 3.2 Event model and topics

Every domain event uses the same envelope (Table 1). `event_id` is deterministic: for system-emitted events it is the first 32 hex characters of `SHA-256(request_id | type | attempt | extra)`. A component that re-emits an event after a crash therefore produces a duplicate. `request_id` is the Kafka key, so all events of one study are ordered within a partition. `causation_id` points at the event that caused the current one, which makes the event graph auditable. `attempt` distinguishes retries of the same study.

**Table 1. Event envelope.**

| Field | Type | Meaning |
|---|---|---|
| `event_id` | string | Deterministic ID; duplicates are harmless |
| `type` | string | One of 17 catalog types |
| `schema_version` | integer | Payload schema version (1) |
| `request_id` | string | Study correlation ID; Kafka key |
| `causation_id` | string / null | ID of the causing event; null only for `StudyUploaded` |
| `attempt` | integer | Generation attempt (0 before the first draft) |
| `producer` | string | Component that emitted the event |
| `ts` | number | Producer timestamp, seconds since epoch |
| `payload` | object | Type-specific body, validated against the catalog |

The topics are listed in Table 2. `study.events` is the event log and carries every domain event. `draft.jobs` is a command topic for workers. `draft.retry.5s` and `draft.retry.30s` hold delayed retries. `study.state` is compacted and stores the latest lifecycle state per study; workers keep a local cache of it for idempotency. `study.dlq` receives refused events and dead studies.

**Table 2. Kafka topics.**

| Topic | Partitions | Purpose |
|---|---:|---|
| `uploads` | 4 | Raw uploads |
| `study.events` | 4 | Domain event log, keyed by `request_id` |
| `draft.jobs` | 4 | `DraftRequested` commands for GPU workers |
| `draft.retry.5s` | 1 | Delayed retries, first backoff |
| `draft.retry.30s` | 1 | Delayed retries, second backoff |
| `study.state` | 4 | Compacted latest state per study |
| `study.dlq` | 1 | Refused events and dead studies |

### 3.3 Ingestion and validation

The validator is a Spark Structured Streaming job that reads `uploads`, parses a permissive schema, and deduplicates re-sent copies within a 10-minute watermark. It performs five checks: message format, task, model version, scan existence and checksum, and item membership in the catalogue. The scan manifest and item catalogue are broadcast to the executors; scans uploaded through the review app are checked one at a time against `store/uploads`.

For a valid upload, the validator emits `StudyUploaded` followed by `StudyValidated` in one ordered Kafka write. For an invalid upload, it emits `StudyUploaded` (if the message is well formed) followed by `StudyRejected`, or only `StudyRejected` if the message cannot be parsed. Deterministic event IDs mean that a validator restart which re-emits a batch produces exact duplicates; the orchestrator counts them as repeats and does not schedule a second GPU job.

### 3.4 Orchestration and lifecycle

The orchestrator reads `study.events`, groups by `request_id`, sorts events by partition and offset, and runs `statemachine.step` inside Spark's `applyInPandasWithState`. The state is checkpointed, so a restart resumes with every study's state intact. For each input event, the state machine returns the next state and zero or more output events, which are written to `study.events`, `draft.jobs`, `draft.retry.*`, `study.state` and `study.dlq` as appropriate.

![Figure 2](figures/fig2_lifecycle.png)

*Figure 2. Study lifecycle. The main path is `UPLOADED → QUEUED → GENERATING → GENERATED → COMPLETED`. Retryable failures move to `RETRY_WAIT` with 5 s / 30 s backoff; permanent failures, rejection, exhausted retries and review rejection end in `DEAD`. A flagged draft waits in `NEEDS_REVIEW` until a reviewer approves, edits, rejects or requeues it. Illegal or duplicate events are refused to `study.dlq`.*

The main path is `NEW → UPLOADED → QUEUED → GENERATING → GENERATED → COMPLETED`. A valid upload emits `StudyValidated`, which moves the study to `QUEUED` and emits a `DraftRequested` event to both the event log and `draft.jobs`. A worker claims the job with `DraftStarted`. A successful generation emits `DraftGenerated`; if no review flag is set, the study moves to `GENERATED`. The lake writer stores the report and publishes `DraftStored`, moving the study to `COMPLETED`.

Failures are explicit. A retryable error (`scan_file_missing`, `cuda_oom`, `generation_error`, `timeout`) moves the study to `RETRY_WAIT`, schedules the next attempt on `draft.retry.5s` or `draft.retry.30s`, and stops after three attempts. A permanent error, a validator rejection, exhausted retries or a reviewer rejection moves the study to `DEAD` and writes a dead-letter record with the stage and reason. A duplicate or illegal event does not change state: it produces a `TransitionRejected` event and a DLQ entry. 

The state machine also handles human review. A `DraftGenerated` event whose draft trips a review flag moves the study to `NEEDS_REVIEW` instead of `GENERATED`, and the orchestrator publishes `ReviewRequested`. The lake writer stores a report only for a study in `GENERATED` or `COMPLETED`, so a flagged draft stays parked. A reviewer can approve, edit, reject, or requeue the study. Approval or an edit moves the study to `GENERATED`; rejection moves it to `DEAD`; a requeue moves it to `QUEUED` with a fresh retry budget, at most three times. Review decisions are ordinary events and pass through the same state machine checks.

### 3.5 Batched GPU inference

The GPU worker consumes `draft.jobs`, checks the compacted `study.state` cache, and skips work that is already done, dead, or superseded by a later attempt. It then fetches the scan, verifies its checksum, emits `DraftStarted`, runs the model, emits `DraftGenerated` or `DraftFailed`, flushes the producer, and then commits the Kafka offset. The worker never decides whether to retry: it reports the outcome, and the orchestrator decides.

MindLLM has two properties that constrain batching. First, the fMRI encoder expects one subject per pass. Second, the model's single-item `generate()` loops over items one at a time; a naive padded batch would continue from padding because the tokenizer right-pads prompts. The system uses `generate_batched`: it re-packs each row left-padded, calls `lm.generate` once for the batch, and returns drafts in request order. Workers group requests by subject and cut each subject's group into GPU batches. A worker can poll more jobs than its batch size so that batches fill even when traffic mixes subjects.

MindLLM builds roughly 1.7 million instruction records at load time to look up 64 thousand servable items, which takes about 12 minutes per worker start. The final system builds the prompts once into `store/prompts.pkl` and reuses MindLLM's own `process_sample` and collator. A worker now starts in seconds, which matters for restarts and for adding a second GPU worker.

### 3.6 Read models and exactly-one-report semantics

The lake writer is a Spark Structured Streaming job that consumes `study.events`, `study.state` and `study.dlq` and maintains Delta tables (Table 3). It uses MERGE operations keyed by event or study ID, so replaying a batch is harmless. The most important table is `reports`: one row per study. A `DraftGenerated` event is first written to `pending_drafts`. It becomes a report only when the orchestrator's state shows the draft was accepted (`GENERATED` or `COMPLETED` at that attempt), or when the study already has a report (a repeat delivery). Forged or refused drafts stay parked and never enter `reports`. When a report is inserted, the writer publishes `DraftStored`, which completes the study.

**Table 3. Delta read models.**

| Table | Key | Contents |
|---|---|---|
| `events` | `event_id` | Every envelope once; duplicates disappear |
| `reports` | `request_id` | One row per study; first accepted draft wins; `n_deliveries` counts repeats |
| `pending_drafts` | `generated_event_id` | Drafts waiting for the orchestrator's verdict |
| `study_status` | `request_id` | Latest lifecycle state and counters |
| `dead_letters` | `request_id` | Latest dead study with stage and reason |
| `reviews` | `event_id` | Review requests and decisions |
| `dlq` | append | Everything refused, as received |

This design gives *effectively exactly-once* output without a single distributed transaction. Transport is at-least-once: a worker may publish a draft and die before committing, so the job is served again. Idempotency is layered: the worker checks `study.state`, the orchestrator ignores a duplicate `DraftGenerated`, `events` MERGEs on `event_id`, and `reports` MERGEs on `request_id`. The accounting gate then verifies the invariant over the resulting tables.

### 3.7 Retries, dead letters and accounting

The retry relay holds `DraftRequested` messages on `draft.retry.*` until their `not_before` timestamp, then moves them to `draft.jobs`. It pauses a partition when its head message is not due yet, so one waiting retry does not block other partitions, and it commits only after the job is safely on `draft.jobs`. This keeps retries out of the hot path and avoids busy-waiting.

The accounting check is a separate, non-Spark program that reads the replay log and the Delta tables. For each sent request it computes an outcome: `COMPLETED` means a report, `DEAD` means a dead letter with a reason, `NEEDS_REVIEW` means waiting for a human, and anything else is `UNACCOUNTED`. It also checks duplicate report rows, wasted GPU generations, broken causation links, studies split across partitions, foreign report rows, unreviewed flagged reports, and edited reports missing the edit. A run passes only if all of these conditions hold. This gate is what turns "the pipeline looks healthy" into a testable claim.

### 3.8 Human review

A draft is flagged for review if it is empty or repetitive, if it is in a random audit sample, or if a learned policy asks for it after a retry. The review app exposes an upload form, a queue and a study view; it is token-gated and checks the same-origin header. A reviewer can approve, edit, reject, or send the study back to the GPU. The edited text is stored as the report's `draft`, the model's original text is kept as `model_draft`, and the decision is recorded in `reviews`. The `review.py learn` command turns decisions into a policy suggestion and the edits into a feedback set.

### 3.9 Deployment

We ran VoxelStream on a server (the homelab host) running Ubuntu Linux, with Kafka and Spark in Docker, and used a MacBook Pro for inference. The homelab runs Kafka, the three Spark jobs, the retry relay, the review app and the static site in Docker. The MacBook runs the MindLLM worker on Apple Silicon (MPS), and joins the same Kafka broker over a Tailscale network. The Kafka broker exposes an external listener on the tailnet; the Mac consumes `draft.jobs` in the same consumer group as any other worker. State lives on the homelab: `store/` for scans and prompts, `lake_events/` for Delta tables and checkpoints.

![Figure 3](figures/fig3_deployment.png)

*Figure 3. Deployment topology. The homelab runs the Kafka broker and the Spark control plane in Docker. The MacBook Pro runs the MindLLM worker on MPS and joins the same broker over the tailnet. The lake and the scan store stay on the homelab.*

---

## 4. Implementation

The system is implemented in Python. Producers and workers use `confluent-kafka`; the Spark jobs use Spark 4.0.1 with `delta-spark` 4.0.0 and Kafka connectors. The broker is Kafka 4.1 in KRaft mode (no ZooKeeper). The review app uses the Python standard library HTTP server, and the deployment uses Docker Compose on the homelab and a LaunchAgent on the Mac.

MindLLM is kept as a git submodule. We applied three patches to adapt it to our use case: a batched generation path, optional memory knobs (encoder chunking and last-position logits), and MPS support for Apple Silicon. The model checkpoint, Vicuna-7B weights and NSD files live outside the repository in a git-ignored `data/` directory and are symlinked into MindLLM.

The code is organized around the event model: `events/envelope.py` defines the envelope and the 17-type catalog; `events/statemachine.py` is pure Python and can be tested without Spark; `events/validator.py`, `events/orchestrator.py`, `events/lake_writer.py` and `events/retry_relay.py` are the streaming jobs; `events/worker.py` is the GPU worker; `events/accounting.py` is the verifier; and `events/review.py` plus `events/review_app.py` implement human review. JSON Schemas for all event types are generated from the same catalog into `schemas/`. The benchmark and replay drivers live in `bench/` and `pipeline/`.

---

## 5. Evaluation

### 5.1 Experimental setup

All throughput numbers were measured on the NYU Torch cluster with NVIDIA H100 80GB GPUs, one node, one or two GPUs. The full pipeline ran in a single SLURM job with Kafka, the three Spark jobs, the retry relay and the MindLLM workers. Model-only measurements used one H100; the memory experiments used an L40S with a 24 GiB software cap. The Mac worker was used for deployment, not for the throughput tables.

The workload is the Natural Scenes Dataset test split: 8 subjects, 21,118 single-trial scans and 64,351 servable requests over four tasks (COCO caption, COCO QA, caption of the previous image, and A-OKVQA [9], [10], [12]). Each request carries one scan and one prompt; a scan can appear in several requests with different tasks. Since we lacked a clinical dataset, we used NSD to show our work. Arrivals are simulated by replaying historical trials at controlled rates. We measure drafts generated per second, reports stored per second, upload-to-stored latency (p50, p95), GPU memory, and caption/QA quality with the standard metrics.

### 5.2 Batching the model

Table 4 and Figure 4 show the model alone on one H100. Batching is the dominant lever: throughput rises from 7.2 drafts/s at batch 1 to 64.2 at batch 64, an 8.9× improvement. GPU memory grows from 13.5 GiB to 23.5 GiB. The gains diminish after batch 32; batch 64 is 20% faster than batch 32 but uses 28% more memory.

**Table 4. Model-only batching on one H100 (128 requests, subject 1).**

| Batch | Drafts/s | s per GPU pass (median) | GPU memory (GiB) | Identical to batch 1 |
|---:|---:|---:|---:|---:|
| 1 | 7.2 | 0.18 | 13.5 | 100% |
| 2 | 10.4 | 0.20 | 13.7 | 95% |
| 4 | 16.6 | 0.24 | 14.0 | 95% |
| 8 | 26.4 | 0.29 | 14.6 | 93% |
| 16 | 41.5 | 0.38 | 15.9 | 91% |
| 32 | 53.4 | 0.59 | 18.4 | 92% |
| 64 | 64.2 | 1.00 | 23.5 | 94% |

![Figure 4](figures/batching.png)

*Figure 4. Model-only batching. Throughput and GPU memory as a function of batch size.*

### 5.3 End-to-end throughput and latency

Table 5 and Figure 5 show the full pipeline on a burst of 2,000 mixed-subject requests. At batch 1 the pipeline stores 6.5 reports/s with median latency 150 s; at batch 32 it stores 32.8 reports/s with median 45 s. These are burst latencies, including queueing behind the full 2,000-request burst; at a steady 1× load, median latency is about 20 s (Figure 6). The 5× improvement over the unbatched pipeline comes from the GPU batch, not from more workers: two lanes on one GPU (16×2) give only a small gain over one lane (16×1), because one batched lane already keeps the GPU busy. Generation reaches 43.0 drafts/s at batch 32, about 80% of the model-alone 53.4; stored throughput is lower (32.8 reports/s) because storage is the next stage.

**Table 5. Full pipeline on one H100 (burst of 2,000 requests).**

| Batch × lanes | Drafts/s | Reports/s | Upload → stored p50 / p95 |
|---|---:|---:|---:|
| 1 × 1 | 6.9 | 6.5 | 150 s / 291 s |
| 8 × 1 | 20.1 | 17.7 | 62 s / 105 s |
| 16 × 1 | 31.3 | 25.6 | 42 s / 78 s |
| **32 × 1** | **43.0** | **32.8** | 45 s / 61 s |
| 16 × 2 | 33.5 | 28.2 | 43 s / 71 s |

![Figure 5](figures/capacity_1gpu.png)

*Figure 5. Capacity by configuration on one GPU. Batching moves the pipeline from single-digit to tens of reports per second; a second worker lane adds little.*

Latency has two regimes. When the GPU keeps up, most of the time is storage: the lake writer commits in micro-batches every few seconds, and generated-to-stored latency has a median of 7–13 s. Under load, the dominant term is the wait for a GPU. Figure 6 shows a 120 s load sweep at 0.5×, 1× and 1.5× the measured capacity. Median upload-to-stored latency is 19.7, 20.8 and 28.4 s respectively; p95 is 27.5, 29.7 and 37.0 s. At 1.5× the backlog grows for the whole run, so the bounded latency is a property of the 120 s window, not a steady state. Bursts of 100, 1,000 and 5,000 requests drain at 4.3, 27.2 and 39.4 reports/s, with median latency 12.7, 24.6 and 68.2 s.

![Figure 6](figures/load_sweep.png)

*Figure 6. Load sweep on one GPU at batch 32. The pipeline holds median latency near 20 s up to capacity; at 1.5× the queue grows.*

![Figure 7](figures/stage_breakdown.png)

*Figure 7. Stage breakdown. Validation is about 1.5 s and generation 1–6 s per request; storage is the largest term when the GPU is not the bottleneck.*

### 5.4 Scaling to two GPUs

Table 6 and Figure 8 show two H100s with one worker per GPU sharing the same `draft.jobs` topic (four partitions allow up to four workers without changes). On a 4,000-request burst, generation scales 1.93× with the second GPU, and stored throughput rises from 37.5 to 66.4 reports/s at batch 32, or 72.9 at batch 64. With two GPUs at batch 64, a 10,000-request burst drains at 93.3 reports/s, and a steady offered load of 109 requests/s is stored at 93.7 reports/s with median 25.9 s. We therefore quote about **94 reports/s sustained on two GPUs**, roughly 2.4× the one-GPU sustained rate.

**Table 6. Two-GPU capacity (burst of 4,000 requests).**

| Configuration | Drafts/s | Reports/s | Upload → stored p50 / p95 | GPU busy while generating |
|---|---:|---:|---:|---:|
| Batch 32, 1 GPU | 43.8 | 37.5 | 60.2 / 106.5 s | 89% / idle |
| Batch 32, 2 GPUs | 84.6 | 66.4 | 44.1 / 60.2 s | 91% / 88% |
| Batch 64, 2 GPUs | 103.1 | 72.9 | 36.6 / 54.9 s | 90% / 89% |

![Figure 8](figures/capacity_2gpu.png)

*Figure 8. Two-GPU capacity. Generation scales 1.93× with the second GPU; storage becomes the limiting stage.*

The second GPU does not remove the storage limit. With two GPUs at batch 64, generation runs at about 109 drafts/s during the 10,000 burst while storage runs at about 93 reports/s. A separate Spark-only ceiling with instant fake workers stored about 110 reports/s, so the lake writer, not the GPUs, is the next bottleneck. A third GPU would mostly add queueing in front of the writer. We did not measure beyond two GPUs because the cluster allocation is two GPUs per user.

### 5.5 Reliability and fault injection

We ran six fault scenarios with 300 requests each and fake workers on CPU, so the faults dominate.

**Table 7. Fault scenarios (300 requests each).**

| Scenario | Recovered? |
|---|---|
| GPU worker killed mid-stream  | ✅ |
| Worker crashes after publishing, before committing | ✅ |
| Scan file removed for 15 s  | ✅ |
| Validator (Spark) restart  | ✅ |
| Orchestrator (Spark) restart |  ✅  |
| Forged / malformed events injected | ✅ |

### 5.6 Output parity

To check that the streaming path does not change the model, we sent 1,550 test trials—all 8 subjects and all 4 tasks—through Kafka at batch size 1 and compared each stored draft with the standalone MindLLM output. **All drafts were identical.** At larger batches, 91–95% are identical, with differences attributable to bf16 rounding. This is the pass condition we set for the pipeline: the system may add latency, but it should not change the output.

### 5.7 Quality and scan dependence

Quality is measured on up to 50 items per subject-task (350–400 per task). These are benchmark metrics on NSD, not a measure of clinical accuracy or diagnostic utility. The control replaces the subject's scan with another trial from the same subject while keeping the prompt. If the model reads the scan, quality should drop. Table 8 and Figure 9 show the result. COCO captioning drops from CIDEr 0.431 to 0.073, a paired difference of +0.357 (95% CI +0.298 to +0.418). COCO QA drops from 49.2% to 30.2% (+19.0 points, CI +14.0 to +24.0). The previous-image caption task is null, as expected: a single trial should not contain the previous image. A-OKVQA is also null: accuracy is 41.2% with the own scan and 40.5% with another scan, and 68% of answers are unchanged when the scan is swapped. The model answers A-OKVQA mostly from the question, not from the scan.

**Table 8. Wrong-scan control (up to 50 items per subject-task; paired bootstrap 95% CI).**

| Task | Metric | Own scan | Another scan | Difference (95% CI) |
|---|---|---:|---:|---:|
| COCO caption | CIDEr | 0.431 | 0.073 | +0.357 (+0.298, +0.418) |
| COCO QA | Accuracy | 49.2% | 30.2% | +19.0 pts (+14.0, +24.0) |
| COCO caption, previous image | CIDEr | 0.081 | 0.073 | +0.008 (−0.012, +0.028) |
| A-OKVQA | Accuracy | 41.2% | 40.5% | +0.7 pts (−3.3, +4.5) |

![Figure 9](figures/quality_control.png)

*Figure 9. Quality with the subject's own scan versus another trial's scan. Captions and COCO QA use the scan; the previous-image task and A-OKVQA do not.*

The full caption metrics tell the same story. For the current image, BLEU-4 is 0.083 vs 0.017, ROUGE-L 0.429 vs 0.317, METEOR 0.172 vs 0.098, CIDEr 0.431 vs 0.073 and SPICE 0.090 vs 0.023. For the previous image, all five differences are near zero. Subject 8 is an outlier: caption CIDEr 0.09 versus 0.38–0.61 for the other subjects, and QA accuracy 32% versus 44–56%. We report this rather than hiding it; a production system might route such cases to review, while our prototype simply exposes the case.

### 5.8 Memory experiments

We also tested three memory optimizations on an L40S with a 24 GiB cap. Encoder chunking (chunks of 8) and last-position-only logits reduced peak memory without changing throughput or quality: 34.0 and 34.3 drafts/s versus 33.7 baseline, caption CIDEr 0.427 versus 0.429, and QA within 0.2 points. They are off by default and are the knobs worth enabling on a smaller GPU. A 4-bit KV cache allowed a larger batch but was 2–4× slower because every decode step dequantizes the whole cached prefix; the best quantized run reached 16.1 drafts/s versus 32.4 for full precision at batch 64. The scan control still held under quantization. We therefore did not use KV quantization in the reported pipeline.

---

## 6. Discussion

**Batching is a systems property.** The largest single improvement came from changing how work reaches the GPU: batches, one `lm.generate` call, and subject-aware grouping. A batch size larger than the number of jobs a worker polls cannot be filled; a batch that mixes subjects is split by the encoder anyway. The 5× end-to-end gain is the result of aligning these layers.

**Exactly-once.** Kafka, Spark and Delta each provide useful guarantees, but the end-to-end invariant spans a Python producer, a Spark state machine, a GPU worker and a MERGE writer. We chose idempotency at every step and a post-hoc accounting gate instead of a single transactional protocol. A run with one unaccounted request fails. This made silent failures visible and turned fault injection into a pass/fail test rather than a log review.

**The event log is the audit trail.** Because every state change is an event with a deterministic ID and a causation link, the system can reconstruct what happened to a study, detect a broken chain, and count wastes and benign repeats. The same log feeds the Delta read models, the review queue and the accounting gate. This is a practical benefit of event sourcing in a scientific pipeline: the data needed to debug a run is already part of the run.

**Storage becomes the bottleneck before the GPU does.** Once generation is batched, the lake writer's micro-batch commits dominate latency when the GPU keeps up, and they cap throughput at about 94 reports/s on two GPUs. The Spark-only ceiling is about 110 reports/s. If latency matters more than throughput, the next step is to reduce the storage path—smaller micro-batches, a faster MERGE layout, or a separate report table per time window—rather than to add a third GPU.

---

## 7. Limitations

- **Simulated arrivals.** Uploads are historical NSD trials replayed at controlled rates, not scanner output. Burst and load results are therefore controlled experiments, not a deployment trace.
- **Single trials.** Each request carries one scan, as a real stream would. MindLLM's published numbers average the roughly three repeats of each image, so our quality numbers are not directly comparable to the paper's.
- **Two GPUs, one node.** Capacity is measured on one and two H100s in one node. More GPUs, multiple nodes, and network-attached storage are not tested.
- **Research prototype, not a medical device.** NSD subjects look at photographs; there are no patients and no clinical ground truth.
- **No end-to-end transaction.** The system provides exactly-one-report semantics through idempotency and verification, not through a single distributed transaction. A bug that violates an assumption could still produce a duplicate.

---

## 8. Conclusion

VoxelStream shows that an fMRI-to-text model can be run as a continuous, event-driven prototype. The system combines a Kafka event log, Spark Structured Streaming, subject-aware batched GPU inference and Delta Lake read models; a per-study state machine owns retries, dead letters and human review; idempotent workers and a MERGE writer produce exactly one report per study; and an accounting gate verifies the invariant. On NSD with one H100, batching raises end-to-end throughput from 6.5 to 32.8 reports/s and keeps median latency near 20 s at capacity; two H100s sustain about 94 reports/s. The pipeline reproduces the standalone model on every parity draft, passes six fault scenarios, and exposes the cases where the model does—and does not—use the scan. It is a proof of concept, not a medical device. We hope the design is useful to others prototyping streaming systems for large scientific models, where correctness, auditability and the human in the loop matter as much as the model itself.

---

## References

[1] W. Qiu, Z. Huang, H. Hu, A. Feng, Y. Yan, and R. Ying. MindLLM: A Subject-Agnostic and Versatile Model for fMRI-to-Text Decoding. In *Proceedings of the 42nd International Conference on Machine Learning (ICML)*, PMLR 267:50572–50593, 2025. arXiv:2502.15786.

[2] E. J. Allen, G. St-Yves, Y. Wu, J. L. Breedlove, J. S. Prince, L. T. Dowdle, M. Nau, B. Caron, F. Pestilli, I. Charest, J. B. Hutchinson, T. Naselaris, and K. Kay. A massive 7T fMRI dataset to bridge cognitive neuroscience and artificial intelligence. *Nature Neuroscience*, 25(1):116–126, 2022.

[3] W.-L. Chiang, Z. Li, Z. Lin, Y. Sheng, Z. Wu, H. Zhang, L. Zheng, S. Zhuang, Y. Zhuang, J. E. Gonzalez, I. Stoica, and E. P. Xing. Vicuna: An Open-Source Chatbot Impressing GPT-4 with 90%* ChatGPT Quality. 2023.

[4] M. Armbrust, T. Das, L. Sun, B. Yavuz, S. Zhu, M. Murthy, J. Torres, H. van Hovell, A. Ionescu, A. Łuszczak, M. Świtakowski, M. Szafrański, X. Li, T. Ueshin, M. Mokhtar, P. Boncz, A. Ghodsi, S. Paranjpye, P. Senster, R. Xin, and M. Zaharia. Delta Lake: High-Performance ACID Table Storage over Cloud Object Stores. *Proceedings of the VLDB Endowment*, 13(12):3411–3424, 2020.

[5] J. Kreps, N. Narkhede, and J. Rao. Kafka: a Distributed Messaging System for Log Processing. In *Proceedings of the NetDB Workshop*, 2011.

[6] M. Armbrust, T. Das, J. Torres, B. Yavuz, S. Zhu, R. Xin, A. Ghodsi, I. Stoica, and M. Zaharia. Structured Streaming: A Declarative API for Real-Time Applications in Apache Spark. In *Proceedings of SIGMOD*, 2018.

[7] M. Zaharia, M. Chowdhury, T. Das, A. Dave, J. Ma, M. McCauley, M. J. Franklin, S. Shenker, and I. Stoica. Resilient Distributed Datasets: A Fault-Tolerant Abstraction for In-Memory Cluster Computing. In *Proceedings of NSDI*, 2012.

[8] T. Horikawa and Y. Kamitani. Generic decoding of seen and imagined objects using hierarchical visual features. *Nature Communications*, 8:15037, 2017.

[9] T.-Y. Lin, M. Maire, S. Belongie, J. Hays, P. Perona, D. Ramanan, P. Dollár, and C. L. Zitnick. Microsoft COCO: Common Objects in Context. In *Proceedings of ECCV*, 2014.

[10] S. Antol, A. Agrawal, J. Lu, M. Mitchell, D. Batra, C. L. Zitnick, and D. Parikh. VQA: Visual Question Answering. In *Proceedings of ICCV*, 2015.

[11] K. Marino, M. Rastegari, A. Farhadi, and R. Mottaghi. OK-VQA: A Visual Question Answering Benchmark Requiring External Knowledge. In *Proceedings of CVPR*, 2019.

[12] D. Schwenk, A. Khandelwal, C. Clark, K. Marino, and R. Mottaghi. A-OKVQA: A Benchmark for Visual Question Answering using World Knowledge. In *Proceedings of ECCV*, 2022.

[13] R. Vedantam, C. L. Zitnick, and D. Parikh. CIDEr: Consensus-based Image Description Evaluation. In *Proceedings of CVPR*, 2015.

[14] S. Banerjee and A. Lavie. METEOR: An Automatic Metric for MT Evaluation with Improved Correlation with Human Judgments. In *Proceedings of the ACL Workshop on Intrinsic and Extrinsic Evaluation Measures for Machine Translation and/or Summarization*, 2005.

[15] P. Anderson, B. Fernando, M. Johnson, and S. Gould. SPICE: Semantic Propositional Image Caption Evaluation. In *Proceedings of ECCV*, 2016.

[16] C.-Y. Lin. ROUGE: A Package for Automatic Evaluation of Summaries. In *Proceedings of the ACL Workshop on Text Summarization Branches Out*, 2004.

---

## Appendix A. Event Catalog

| Event | Producer | Purpose |
|---|---|---|
| `StudyUploaded` | uploader | A new study (scan + task) arrives |
| `StudyValidated` | validator | Format, task, model, scan and item checks passed |
| `StudyRejected` | validator | A study that fails validation |
| `StudyDeadLettered` | orchestrator | A study that cannot finish after retries |
| `TransitionRejected` | orchestrator | An illegal or duplicate event |
| `DraftRequested` | orchestrator | A validated study is queued for a GPU |
| `DraftStarted` | worker | A worker claims a batch |
| `DraftGenerated` | worker | A draft was generated |
| `DraftFailed` | worker | Generation failed (retryable or permanent) |
| `DraftSkipped` | worker | The study was already finished |
| `DraftRetryScheduled` | orchestrator | Backoff before the next attempt |
| `DraftStored` | lake writer | The report is committed to Delta |
| `ReviewRequested` | orchestrator | A draft is flagged for human review |
| `ReviewApproved` | reviewer | A reviewer accepted the draft |
| `ReviewEdited` | reviewer | A reviewer edited the draft |
| `ReviewRejected` | reviewer | A reviewer rejected the draft |
| `StudyRequeued` | reviewer | A study is sent back for another GPU attempt |

## Appendix B. Reproducibility

The repository contains the full pipeline, the event schemas, the benchmark drivers and the saved summaries behind every table. A run is considered valid only if the accounting gate passes. The main entry points are:

```bash
# model alone: parity, batching, quality
sbatch bench/run_model_bench.sbatch

# full pipeline, one GPU
sbatch bench/run_pipeline_bench.sbatch --out bench/out/pipeline_h100_v2 \
    --standalone bench/out/h100/quality_items.parquet \
    --configs 1x1,8x1,16x1,32x1,16x2 --cap-n 2000 --load-s 120 --strict

# two GPUs
sbatch --gres=gpu:2 bench/run_pipeline_bench.sbatch --out bench/out/pipeline_h100_2gpu --gpus 2 \
    --configs 32x1,32x2,64x2 --cap-n 4000 --load-s 120 --bursts 1000 5000 10000 \
    --steps capacity load bursts --strict

# reliability scenarios and the Spark-only ceiling
sbatch bench/run_cpu_validation.sbatch
```

The committed `bench/out/` directories keep the summary and accounting JSON files plus the figures; raw logs, replay traces and per-request parquet files are re-created by a run. The deployment instructions are in `deploy/homelab/README.md` and `deploy/mac/README.md`.
