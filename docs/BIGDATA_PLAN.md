# Big Data Project Plan: Distributed fMRI-to-Text Decoding with MindLLM

**Course:** NYU Big Data, Fall 2026  
**Status:** Proposed implementation; model inference and dataset loading have not yet been tested locally.  
**Research checked:** October 28, 2026

## 1. Project Summary

Build a scalable research pipeline that accepts requests referencing preprocessed fMRI responses, uses MindLLM to generate stimulus-related captions or answers, and stores predictions, evaluation results, and operational metrics.

The system will use **Kafka for asynchronous request ingestion**, **Spark Structured Streaming for validation, metadata joins, and analytics**, **S3 or MinIO for data storage**, and **persistent GPU workers for MindLLM inference**.

This extends the systems approach of the existing MedGemma chest X-ray project to a different modality. It is not a model-ID-only replacement: MindLLM requires its own brain encoder, input representation, and inference integration.

### Proposed title

**NeuroStream: Scalable fMRI-to-Text Decoding and Cross-Subject Evaluation**

### Core research questions

1. How do arrival rate, Kafka partitions, worker count, and inference batch size affect throughput and tail latency?
2. Can the pipeline recover from duplicate messages, malformed inputs, and worker failures without losing requests or creating duplicate logical results?
3. How does decoding quality vary across tasks and subjects, including a held-out-subject setting supported by the published checkpoint and splits?
4. What are the bottlenecks: feature loading, brain encoding, language generation, or stream processing?

## 2. Scope and Scientific Framing

### What the model predicts

MindLLM maps preprocessed fMRI responses and a text instruction to a textual output, such as a caption describing an image viewed during an experiment or an answer to a question about that stimulus.

It combines a specialized fMRI encoder with an off-the-shelf language model; the published implementation uses **Vicuna-7B**.

### Important boundaries

- **fMRI is not structural MRI.** An ordinary MRI slice sent to MedGemma is not equivalent to a brain-activity response sent to MindLLM.
- Start with the released **preprocessed, trial-associated responses**, not raw scanner ingestion or a new fMRI preprocessing pipeline.
- Kafka will replay historical research examples at controlled rates. Describe this as **simulated streaming**, not live scanner integration.
- The underlying NSD cohort contains healthy research participants. The project is not disease diagnosis, clinical report generation, or unrestricted decoding of private thoughts.
- Keep stimulus images, reference captions, and reference answers out of inference inputs. They are evaluation assets, not shortcuts for the model.
- No training of a new foundation model is required for the MVP. Fine-tuning is an optional extension after successful baseline reproduction.

## 3. Model and Dataset

| Resource | Location | Role |
| --- | --- | --- |
| MindLLM checkpoint | https://huggingface.co/BoltzmachineQ/MindLLM | Released `mindllm-base.ckpt`; integrate through the official code rather than assuming a standalone Transformers pipeline |
| Brain Instruction Tuning data | https://huggingface.co/datasets/BoltzmachineQ/brain-instruction-tuning | Subject data, stimulus mappings, region information, and instruction-task assets |
| Official implementation | https://github.com/Graph-and-Geometric-Learning/MindLLM | Environment, model assembly, preprocessing expectations, and evaluation procedures |
| Paper | https://arxiv.org/abs/2502.15786 | Architecture, task definitions, splits, and reported experiments |
| Natural Scenes Dataset | https://naturalscenesdataset.org/ | Authoritative source and usage conditions for the underlying fMRI data |

### Verified facts and limits

- The paper uses NSD recordings from **8 healthy adults** viewing MS-COCO images.
- The paper describes **980,610 instruction-tuning conversations** constructed from multiple annotation/task sources. This is not the count of independent patients, scans, or unique brain responses.
- The HF data repository includes `nsd0/subject_1.h5` through `nsd0/subject_8.h5`, subject ROI files, stimulus mappings, and task annotations.
- The model repository includes a checkpoint, but assembling the base LLM and brain encoder requires the official implementation.
- At inspection, the data repository had no README or license declaration. Public download availability does not establish unrestricted usage rights.

### Dataset audit: required before large downloads or experiments

1. Review NSD terms, the base LLM's terms, checkpoint licensing, and the conditions of every annotation source used. Resolve permission questions before distributing data or derived artifacts.
2. Pin model, dataset, and code revisions. Inventory file sizes and request only the files needed for the pilot.
3. Inspect one subject file and document shapes, dtypes, voxel selection, normalization, coordinate/region inputs, missing values, and stimulus/trial indexing.
4. Confirm the exact model-input contract. Do not replace expected voxel responses with arbitrary ROI averages or rendered PNGs.
5. Trace several examples end to end: source response, subject, trial, stimulus ID, question, answer, and official split.
6. Count unique participants, trials, stimulus IDs, and task examples separately. Measure actual bytes; do not infer storage scale from conversation count.

**Go/no-go milestone:** Reproduce a small official evaluation or inference path on real data before building the full streaming system. If rights, model assembly, or input alignment cannot be resolved, stop and revise the scope.

## 4. Proposed Architecture

```text
HF research assets
       |
       v
Offline dataset audit / feature packaging
       |
       +----------------------> S3 / MinIO
       |                        features, manifests, evaluation references
       v
Replay producer
       |
       v
Kafka: brain.requests
       |
       v
Spark Structured Streaming
schema validation + metadata joins + dispatch
       |
       v
Kafka: brain.inference.requests
       |
       v
Persistent GPU inference workers
feature fetch -> MindLLM -> prediction
       |
       v
Kafka: brain.results
       |
       v
Spark result ingestion -> Delta tables on S3 / MinIO
       |
       +----> Offline quality evaluation
       +----> Latency / throughput / cohort analytics
       +----> Streamlit dashboard

Invalid or permanently failed requests -> Kafka: brain.dlq
```

### Why each component is needed

- **Kafka:** decouples producers from slow generation, buffers bursts, enables controlled replay, and exposes consumer lag.
- **Spark:** performs distributed validation and enrichment, aggregates metrics, and manages durable analytical tables. It must process actual records rather than act as a wrapper around a driver-side Python loop.
- **S3/MinIO:** stores large signal assets and versioned results without placing full arrays in Kafka messages.
- **GPU workers:** load MindLLM once and reuse it across requests. Avoid loading a 7B model per row or spawning uncontrolled model replicas inside Spark tasks.
- **Delta Lake:** supports idempotent result upserts and reproducible analytical snapshots.

Use one local Kafka broker and a small Spark deployment for the demo. Use additional machines or GPU workers only when available; a single-machine demo does not establish distributed scaling.

## 5. Data Preparation and Request Contract

### Storage layout

```text
s3://brainlake/
  source/                 # permitted, revision-pinned research assets
  features/               # model-compatible, immutable feature shards
  manifests/              # subject/trial/task mappings and split assignments
  evaluation/             # references; not exposed as inference inputs
  tables/predictions/     # Delta table
  tables/metrics/         # aggregated operational and quality metrics
  checkpoints/            # independent Spark query checkpoints
  experiments/            # configurations, summaries, plots
```

Package responses into moderate-sized shards, with an index locating each trial. Benchmark shard size and cache behavior rather than creating an object for every voxel or repeatedly transferring an entire subject file.

Retain spatial and region information required by MindLLM. Record a feature-schema version and checksums so incompatible inputs can be rejected before generation.

### Example request

The fields below are an internal normalized schema, not a claim about the source dataset's exact schema.

```json
{
  "schema_version": "1",
  "experiment_id": "pilot-001",
  "logical_request_id": "DETERMINISTIC_REQUEST_HASH",
  "attempt_id": "UNIQUE_ATTEMPT_ID",
  "dataset_revision": "PINNED_DATASET_COMMIT",
  "model_revision": "PINNED_MODEL_COMMIT",
  "feature_schema": "mindllm-nsd-v1",
  "subject_id": "1",
  "trial_id": "42",
  "task": "coco-caption",
  "prompt_id": "caption-v1",
  "feature_uri": "s3://brainlake/features/subj01/shard0001.npz",
  "feature_key": "trial_000042",
  "enqueued_at": "2026-10-28T12:00:00Z"
}
```

- Compute the logical request ID from dataset revision, subject, trial, task, prompt version, and feature-schema version. Retries retain that ID and change `attempt_id`.
- Use `(experiment_id, logical_request_id, model_revision)` as the logical result key. Distinct load-test experiments remain distinguishable.
- Partition requests by a well-distributed request key. Partitioning only by subject can create hot partitions and limits useful parallelism with eight subjects.
- Retain original trial order separately from replay timestamps. If event time is simulated, label it explicitly; do not present it as a scanner acquisition timestamp.

### Inference integration

1. Build an adapter around the official model-loading and decoding code.
2. Load the checkpoint and required base model once per GPU worker.
3. Fetch indexed features and validate representation, subject mapping, and required metadata.
4. Construct the task prompt without reference answers or stimulus images.
5. Generate with fixed decoding settings and task-specific output limits.
6. Emit prediction text, model/input revisions, token counts, timing fields, and error status.

Start with captioning and one current-stimulus QA task. Leave previous-image/memory tasks for later because they require additional temporal alignment and careful task-specific splits. Cache reusable features only with keys that include the encoder and preprocessing revisions.

## 6. Reliability and Streaming Semantics

Baseline semantics are **at-least-once delivery with idempotent analytical results**. Do not claim end-to-end exactly-once inference.

- Persist successful predictions through the results topic and an idempotent Delta `MERGE` in the result sink.
- Maintain separate Spark checkpoint locations for separate queries and compatible restart configurations.
- Acknowledge inference work only after its result has been successfully published. A crash between publication and acknowledgment may cause duplicate computation; result-key deduplication must handle it.
- Bound retries for transient object-store, broker, and GPU failures. Preserve request identity and attach explicit attempt/error information.
- Route invalid schemas, missing features, and exhausted retries to a dead-letter topic. Provide an explicit replay path after correction.
- Apply backpressure through bounded worker batches, limited in-flight requests, and Spark source-rate controls.
- Use a visible timeout policy; do not silently discard slow requests.
- Separate warm-up/model startup from steady-state benchmark measurements.
- Handle GPU out-of-memory errors explicitly, recording batch reductions and failures rather than hiding them.

Kafka, object storage, and Delta commits do not automatically form a single transaction. Test the actual failure boundaries and document any remaining replay limitations.

## 7. Evaluation Plan

### A. Model quality

- Preserve the published task, stimulus, and subject splits supported by the checkpoint. Audit training overlap before making generalization claims.
- Evaluate captioning with the paper's appropriate metrics, such as BLEU, ROUGE-L, CIDEr, METEOR, and SPICE where dependencies are practical.
- Evaluate QA with the task's official answer normalization and scoring, not one universal string-match rule.
- Report per-subject and per-task results, sample counts, and uncertainty where practical.
- Compare direct offline inference with pipeline inference on identical inputs to detect integration-induced quality changes.
- Include negative controls, such as shuffled response-to-stimulus mappings, to test whether outputs depend meaningfully on brain inputs rather than only language priors.
- Treat an unseen-subject test as a distinct experiment. Only call a subject unseen after verifying checkpoint training provenance.

### B. Systems metrics

Record timestamps for request enqueue, dispatch, worker dequeue, feature loading, model execution, result publication, and durable result storage.

Report:

- Successful logical requests per second and generated tokens per second.
- End-to-end latency: durable result time minus original request enqueue time.
- p50, p95, and p99 latency, with queue wait, feature loading, and model execution reported separately.
- Kafka consumer lag, retry rate, permanent error rate, and duplicate logical-result count.
- GPU utilization/VRAM, CPU/RAM, feature-cache hit rate, and object-store transfer volume.
- Completed, failed, pending, and dead-lettered requests; throughput must not hide dropped work.

Synchronize machine clocks and use monotonic timers for within-process durations. Synchronize CUDA when measuring GPU execution rather than timing only asynchronous kernel submission.

### C. Experiments

1. **Correctness pilot:** Tens of real examples, followed by a few hundred aligned evaluation examples.
2. **Offline baseline:** Measure a persistent worker's sustained throughput and quality before Kafka/Spark overhead.
3. **Load scaling:** Start with 100, 1,000, and 5,000 requests; expand only after measuring runtime and cost.
4. **Arrival-rate stress test:** Replay at roughly 0.25x, 0.5x, 1x, and 1.5x the pilot's measured sustained capacity. Observe queue growth and drain time.
5. **Batching and partitions:** Vary a small, hardware-safe batch-size range and Kafka partition counts independently. Keep model, task mix, and generation limits fixed.
6. **Worker scaling:** Compare one versus multiple GPU workers only if hardware permits. Distinguish added hardware from batching improvements.
7. **Failure recovery:** Inject duplicate events, missing feature objects, worker termination, and Spark restart. Reconcile every submitted request afterward.

Repeated examples may be useful for stress testing, but label them as replayed requests. Report unique-response count, task count, and replay factor separately; repeated prompts are not new biological samples. Use cache-disabled or cold-cache experiments when needed to isolate storage bottlenecks.

## 8. Implementation Milestones

| Phase | Work | Exit criterion |
| --- | --- | --- |
| 0. Feasibility | Permissions, pinned sources, one-subject inspection, official model setup | Real examples decode successfully and input/reference alignment is verified |
| 1. Offline adapter | Stable inference API, task prompts, timing, reference evaluation | Repeatable offline baseline and a small quality report |
| 2. Data layer | Feature shards, manifests, object storage, replay producer | Requests resolve to the correct immutable features |
| 3. Streaming MVP | Kafka topics, Spark validation/enrichment, persistent worker, Delta result sink | Small end-to-end run completes and reconciles without silent loss |
| 4. Reliability | Idempotency, bounded retries, dead-letter replay, restart tests | Failure tests produce correct logical results and an auditable failure ledger |
| 5. Experiments | Load, batch, partition, cache, and available worker comparisons | Reproducible metrics, plots, and clearly stated hardware limits |
| 6. Presentation | Dashboard, architecture, demonstration, limitations | Fresh-start runbook and evidence supporting the final claims |

### MVP versus stretch work

**MVP:** One GPU worker, one caption task plus one QA task, a verified evaluation subset, local Kafka/MinIO, Spark processing, durable results, and recovery/load tests.

**Stretch:** Multiple GPU workers, held-out-subject analysis, richer tasks, request-aware batching, encoder-feature caching, or downstream fine-tuning. Do not make these prerequisites for a working demonstration.

## 9. Proposed Repository Layout

```text
finalproj/
  BIGDATA_PLAN.md
  README.md
  configs/                 # pinned revisions, workloads, generation settings
  infra/                   # broker/object-store/Spark deployment definitions
  src/data/                # audit, manifests, feature packaging
  src/producer/            # deterministic replay and load generation
  src/streaming/           # Spark dispatch, result sink, metrics
  src/inference/           # official-code adapter and persistent workers
  src/evaluation/          # task metrics, baselines, reconciliation
  dashboard/               # compact, pre-aggregated analytical views
  tests/                   # contracts, mappings, duplicates, failure recovery
  experiments/             # small configurations and summaries, not raw data
```

Lock dependency versions, including compatible Spark, Java, Kafka connector, Delta, PyTorch, and official MindLLM requirements. Keep the GPU environment separate from the Spark runtime where that reduces dependency conflicts.

Use a mock worker for infrastructure tests, but label its outputs as synthetic and exclude them from model-quality claims. Review custom checkpoint-loading code; do not run arbitrary untrusted remote code or pickle payloads.

## 10. Compute, Risks, and Deliverables

### Compute and cost controls

- Assume access to a CUDA GPU for the real model path; confirm available VRAM during Phase 0.
- A 7B BF16 language model alone is roughly 14 GB of parameter storage. Encoder weights, activations, KV cache, and runtime overhead add to that; weight size is not a usable VRAM estimate.
- Measure single-request peak VRAM before increasing batch size. Quantization is an optional compatibility experiment, not an assumed supported solution.
- Estimate a run's duration from pilot throughput and include startup/retries. Cap examples and output tokens before committing to long experiments.
- Use the measured dataset inventory to choose local disk and object-store capacity; do not download all available assets by default.

### Main risks and mitigations

| Risk | Mitigation |
| --- | --- |
| Unclear data rights | Review source terms; keep assets private; publish code and permitted aggregate results only |
| Checkpoint/base-model incompatibility | Reproduce the official environment first; pin revisions; isolate the inference adapter |
| Incorrect voxel/trial/stimulus alignment | Add spot-checked fixtures and mapping tests before stream integration |
| Small biological cohort | State the eight-participant limit; avoid broad clinical or population claims |
| Language-prior shortcuts or evaluation leakage | Exclude references from inputs, audit splits, and run negative controls |
| GPU generation dominates all runtime | Report that honestly; separate preprocessing/analytics scaling from model-serving capacity |
| Duplicate computation during recovery | Use stable request identities and idempotent storage; quantify remaining duplicated work |
| Dataset schema or availability changes | Pin revisions, maintain manifests/checksums, and document reproducible subset selection |

### Final deliverables

1. A reproducible research-data subset manifest and documented permission/input audit.
2. A working Kafka + Spark + object-store + MindLLM inference pipeline.
3. Offline versus streaming correctness/quality comparison.
4. Load, latency, resource-use, and recovery experiment results.
5. A dashboard showing queue health, successful/failed work, latency distributions, and task/subject summaries.
6. A runbook and final presentation explaining scientific limits, deployment constraints, and measured systems tradeoffs.

**Success means a correct, recoverable, measurable research pipeline—not simply generating plausible text, replaying duplicate data, or calling an expensive model from a Spark script.**
