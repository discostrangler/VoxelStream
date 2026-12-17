# VoxelStream: a streaming proof of concept for fMRI-to-text generation

**Anushk Pandey, Akshat Mishra, Dipesh Kumar, Shashwat Saket, Shashwat Roy**
NYU Big Data Final Project, Fall 2026

**Report:** [`docs/report/main.pdf`](docs/report/main.pdf) ([Markdown version](docs/report/report.md)) ·
**Slides:** [Presentation](https://docs.google.com/presentation/d/16INkdIsdDyIUNQEsfbAhvMyKlZxK4Z6u8zJyW9mR96I/edit?usp=sharing) ·
**Proposal:** [`docs/FINAL_PROJECT_PROPOSAL.pdf`](docs/FINAL_PROJECT_PROPOSAL.pdf)

VoxelStream is a research prototype that runs an fMRI-to-text model as a continuous, event-driven
service. A study (one single-trial fMRI scan plus a task prompt such as "describe what the subject saw"
or "answer this question about it") is uploaded, validated, queued, sent to a GPU worker running
**MindLLM** (an fMRI encoder in front of Vicuna-7B), and the draft is stored in **Delta Lake** for
review. Every step is an event on **Kafka**; validation, orchestration and storage are **Spark
Structured Streaming** jobs. Every request ends as exactly one report, one dead letter, or one pending
human review, and an accounting gate checks that after every run.

It is a systems proof of concept, not a medical device: all experiments replay the **Natural Scenes
Dataset** (NSD) test split (8 subjects, 21,118 single-trial scans, 64,351 servable requests over four
tasks) on a cluster. There are no patients and no clinical workflow.

The project was proposed as *NeuroStream*; code identifiers, conda environments and the repository URL
keep that name.

### Headline results (real model, full pipeline, NVIDIA H100s)

| | |
|---|---|
| Batching the model | **7.2 → 64.2 drafts/s** on one H100 (batch 1 → 64) |
| Whole pipeline, one H100 | **6.5 → 32.8 reports/s** (unbatched → batch 32, burst of 2,000) |
| Whole pipeline, two H100s | **~94 reports/s sustained**; the Delta lake writer (~110/s) is the next limit |
| Latency, upload → stored report | median **~20 s** up to the measured capacity, p95 < 30 s |
| Exactly one report per study | 21 benchmark runs, 83,696 drafts stored, **0 duplicate report rows** |
| Pipeline vs model alone | **1,550 / 1,550 drafts identical** (8 subjects × 4 tasks, batch 1) |
| Fault injection | **6 / 6 scenarios recovered**, every request accounted for |
| Does the model read the scan? | yes for captions (CIDEr 0.43 vs 0.07 with another trial's scan) and COCO QA (49% vs 30%); **no** for A-OKVQA |

![capacity on one GPU](docs/report/figures/capacity_1gpu.png)

---

## 1. Architecture

![VoxelStream architecture](docs/report/figures/fig1_system_architecture.png)

A replay producer publishes NSD trials as uploads. A Spark validator checks each one and emits domain
events onto the `study.events` log. The orchestrator runs one state machine per study and sends
generation jobs to GPU workers. A Spark lake writer materializes Delta read models and publishes
`DraftStored`, which completes a study. A review app and the accounting gate sit on top of the read
models. (Report §3; figure sources in [`docs/report/make_figures.py`](docs/report/make_figures.py).)

- **One envelope for every event** (`events/envelope.py`): 17 event types, deterministic `event_id`,
  `request_id` as the Kafka key (all events of a study share a partition, so they arrive in order),
  `causation_id` linking each event to its cause, JSON Schemas in `schemas/`.
- **The orchestrator owns the lifecycle.** A state machine (`events/statemachine.py`) runs per study in
  Spark's `applyInPandasWithState`: NEW → UPLOADED → QUEUED → GENERATING → GENERATED → COMPLETED, with
  RETRY_WAIT (5 s / 30 s backoff, 3 attempts), NEEDS_REVIEW and DEAD. Illegal or duplicate events are
  refused to the DLQ, not applied.
- **Subject-aware batched inference.** MindLLM's encoder takes one subject per pass and its `generate()`
  loops one item at a time; workers group jobs by subject and run one left-padded `lm.generate` per
  batch.
- **Workers are idempotent.** Before generating, a worker checks the compacted `study.state` topic and
  skips studies that are already done; it commits its Kafka offset only after the outcome is published.
  The worker reports outcomes; only the orchestrator decides retries.
- **Exactly one report per study.** The lake writer MERGEs on `request_id`; a draft delivered twice
  increments `n_deliveries` instead of adding a row.
- **Human review.** Empty or repetitive drafts, a random audit sample, or a learned policy park a draft
  in NEEDS_REVIEW. In the token-gated review app a reviewer approves, edits, rejects or requeues it; the
  model's original text is kept as `model_draft`.
- **Accounting is the pass/fail gate** (`events/accounting.py`): every request must end as a report, a
  dead letter or a pending review, with no duplicates, no broken causation chains and no study split
  across partitions.

![study lifecycle](docs/report/figures/fig2_lifecycle.png)

### Deployment

![deployment](docs/report/figures/fig3_deployment.png)

- **Homelab control plane** (`deploy/homelab/`): Kafka 4.1 (KRaft), the three Spark jobs, the retry
  relay, the review app and the static site in Docker on a CPU-only Linux server.
- **GPU worker** (`deploy/mac/`): the real MindLLM worker on Apple Silicon (MPS), joined to the same
  Kafka over the tailnet. It auto-starts at login and survives reboots.
- **Local dry run** (`--profile demo worker-dry-run`): fake drafts on CPU, for plumbing tests only.

The throughput numbers below were measured on the NYU Torch cluster, not on the Mac.

## 2. Results

Everything below was measured on NVIDIA H100 80GB GPUs (one, except §2.3) and is reproducible from the
files in `bench/out/`. The full write-up is the [report](docs/report/main.pdf); every number and how it
was obtained is in [`docs/RESULTS.md`](docs/RESULTS.md).

### 2.1 Batching the model

MindLLM's own `generate()` loops one item at a time, and a padded batch would continue from padding. We
added `generate_batched` (left-padded rows, one `lm.generate`) and per-subject batching (the fMRI
encoder handles one subject per pass). 128 requests, subject 1:

| batch | 1 | 2 | 4 | 8 | 16 | 32 | 64 |
|---|---|---|---|---|---|---|---|
| drafts/s | 7.2 | 10.4 | 16.6 | 26.4 | 41.5 | 53.4 | 64.2 |
| GPU memory (GiB) | 13.5 | 13.7 | 14.0 | 14.6 | 15.9 | 18.4 | 23.5 |
| identical to batch 1 | 100% | 95% | 95% | 93% | 91% | 92% | 94% |

The differences at larger batches come from bf16 rounding with padding.

![batching](docs/report/figures/batching.png)

### 2.2 The full pipeline (`bench/out/pipeline_h100_v2/`)

Kafka, the three Spark jobs, the retry relay and the GPU workers run together in one SLURM job.

| batch × worker lanes | drafts generated/s | reports stored/s | upload → stored p50 / p95 |
|---|---|---|---|
| 1 × 1 | 6.9 | 6.5 | 150 s / 291 s |
| 8 × 1 | 20.1 | 17.7 | 62 s / 105 s |
| 16 × 1 | 31.3 | 25.6 | 42 s / 78 s |
| **32 × 1** | **43.0** | **32.8** | 45 s / 61 s |
| 16 × 2 | 33.5 | 28.2 | 43 s / 71 s |

(bursts of 2,000 requests; long latencies here are queueing behind the burst)

- The 5× gain comes from the GPU batch, not from more workers: two lanes on one GPU add little.
- Load sweep, 120 s at a constant rate: median 19.7 / 20.8 / 28.4 s and p95 27.5 / 29.7 / 37.0 s at
  0.5× / 1× / 1.5× capacity. At 1.5× the backlog grows for the whole run.
- Bursts of 100 / 1,000 / 5,000 requests drain at 4.3 / 27.2 / 39.4 reports/s, median latency
  12.7 / 24.6 / 68.2 s.

![load](docs/report/figures/load_sweep.png)

Under load most of a request's time is the wait for a GPU; when the GPU keeps up, the largest part is
storing the report (Delta micro-batches, 7–13 s median).

![stages](docs/report/figures/stage_breakdown.png)

### 2.3 Two GPUs (`bench/out/pipeline_h100_2gpu/`)

One worker per GPU, both reading the same Kafka topic (it has 4 partitions, so up to 4 workers share it
without changes). Bursts of 4,000 requests:

| config | drafts generated/s | reports stored/s | upload → stored p50 / p95 | GPU busy while generating |
|---|---|---|---|---|
| batch 32, 1 GPU | 43.8 | 37.5 | 60 s / 107 s | 89% / idle |
| batch 32, 2 GPUs | 84.6 | 66.4 | 44 s / 60 s | 91% / 88% |
| batch 64, 2 GPUs | 103.1 | 72.9 | 37 s / 55 s | 90% / 89% |

- Generation scales 1.93× with the second GPU.
- With 2 GPUs at batch 64 the pipeline **sustains ~94 reports/s**: a 10,000-request burst drained at
  93.3/s, and a steady 109 requests/s for 120 s was stored at 93.7/s, median 25.9 s from upload to
  report.
- That is close to what Spark/Delta stores with instant fake workers (~110 reports/s,
  `bench/out/spark_ceiling_v2/`). The lake writer, not the GPUs, is the next limit: a third GPU would
  mostly add queueing in front of it. (Not measured: the cluster allows 2 GPUs per user.)

![two GPUs](docs/report/figures/capacity_2gpu.png)

### 2.4 Reliability (`bench/out/failure_tests/`)

Six fault scenarios, 300 requests each, with fake workers on CPU so the faults dominate; each run must
pass the accounting gate.

| scenario | original code | final |
|---|---|---|
| GPU worker killed mid-stream | ✅ | ✅ |
| worker crashes after publishing, before committing | ✅ | ✅ |
| scan file removed for 15 s | ❌ 5 studies stuck | ✅ |
| validator (Spark) restart | ✅ | ✅ |
| orchestrator (Spark) restart | ❌ 9 stuck, 23 wasted GPU drafts | ✅ 0 stuck, 5 wasted |
| forged / malformed events injected | ✅ | ✅ |

### 2.5 Quality, and whether the model uses the scan

Up to 50 items per subject and task (350–400 per task). These are NSD benchmark metrics, not a measure
of clinical accuracy. The control gives the model **another trial's scan** from the same subject with
the same prompt: if the model reads the scan, quality should drop. 95% paired bootstrap CI:

| task | metric | own scan | another scan | difference (95% CI) |
|---|---|---|---|---|
| COCO caption | CIDEr | 0.431 | 0.073 | +0.357 (+0.298, +0.418) |
| COCO QA | accuracy | 49.2% | 30.2% | +19.0 pts (+14.0, +24.0) |
| COCO caption of the *previous* image | CIDEr | 0.081 | 0.073 | +0.008 (−0.012, +0.028) |
| A-OKVQA | accuracy | 41.2% | 40.5% | +0.7 pts (−3.3, +4.5) |

All five COCO caption metrics, own scan vs another scan, 95% CI of the difference:

| caption task | BLEU-4 | ROUGE-L | METEOR | CIDEr | SPICE |
|---|---|---|---|---|---|
| this image | 0.083 vs 0.017 (+0.047, +0.085) | 0.429 vs 0.317 (+0.095, +0.130) | 0.172 vs 0.098 (+0.063, +0.085) | 0.431 vs 0.073 (+0.298, +0.418) | 0.090 vs 0.023 (+0.057, +0.078) |
| previous image | 0.024 vs 0.023 (−0.009, +0.009) | 0.322 vs 0.325 (−0.011, +0.005) | 0.112 vs 0.113 (−0.006, +0.004) | 0.081 vs 0.073 (−0.012, +0.028) | 0.029 vs 0.029 (−0.005, +0.004) |

The previous-image task is null, as expected: a single trial does not contain the previous image.
A-OKVQA answers do not change for 68% of items when the scan is swapped: the model answers from the
question.

![quality](docs/report/figures/quality_control.png)

Subject 8 is an outlier: current-caption CIDEr 0.09 and COCO-QA 32%, against 0.38–0.61 and 44–56% for
subjects 1–7. The benchmark does not identify a cause.

![per subject](docs/report/figures/fig23_per_subject.png)

![examples](docs/report/figures/fig25_examples.png)

### 2.6 Memory experiments (L40S, 24 GiB cap)

Encoder chunking (chunks of 8) and last-position-only logits cut peak memory without changing
throughput or quality (34.0 and 34.3 drafts/s vs 33.7; caption CIDEr 0.427 vs 0.429). They are off by
default and worth enabling on a smaller GPU. A 4-bit KV cache allowed larger batches but was 2–4×
slower (16.1 vs 32.4 drafts/s at batch 64), so it is not used in the reported pipeline.

## 3. What we fixed in the original pipeline

The final code is the team's streaming pipeline plus these fixes (each verified by a failure scenario, a
re-run, or the accounting gate; details in [`docs/RESULTS.md`](docs/RESULTS.md) §1; `git log -p` shows
every change from the original snapshot):

1. **Events of one study landed on different partitions.** Python producers (librdkafka, CRC32) and
   Spark (Java, murmur2) hash keys differently, so events could overtake each other. All producers now
   use `murmur2_random`.
2. **Retries that failed at the scan fetch were stranded** in RETRY_WAIT. Fixed in the state machine
   and verified by the scan-removed failure scenario.
3. **`--batch-size` never batched the GPU** (see 2.1).
4. **A GPU worker took 12 minutes to start** (MindLLM builds 1.7 M instruction records to serve 64 k).
   Prompts are now built once (`store/prompts.pkl`), checked identical, and a worker starts in seconds.
5. **The lake writer stored reports after two full-table MERGEs.** Reports go first now: generated →
   stored median 19.4 → 6.0 s.
6. **Accounting crashed** on a Delta table during its first commit.

## 4. Repository layout

```text
schemas/        17 JSON Schemas, one per event type (regenerate: python events/envelope.py).
events/         the event-driven pipeline: envelope, validator, orchestrator, state machine, retry
                relay, GPU worker, lake writer, accounting; reliability scenarios (failure_tests.py);
                human review (review.py) and the review app (review_app.py, serve.py).
pipeline/       shared utilities: Kafka bootstrap + producer config, scan store, uploads, replay,
                Spark session, KV-cache experiment code.
bench/          experiments: model_bench.py (parity, batching, quality), pipeline_bench.py (capacity,
                load, bursts, parity), plots.py, generation-memory benches, and the sbatch files.
bench/out/      the evidence behind every number above: summary.json + accounting.json + figures per
                run (h100/, pipeline_h100_v2/, pipeline_h100_2gpu/, failure_tests/, spark_ceiling_v2/).
                Raw replay logs and per-request parquet files are re-created by a run, not committed.
demo/           presentation site (demo/site/) and the recorded run it renders (demo/recorded_run/).
deploy/         homelab Docker control plane (deploy/homelab/) and the Mac MPS worker (deploy/mac/).
kafka/          single-node KRaft broker: config, start/stop, topic creation.
docs/report/    the final report (main.tex, main.pdf, report.md) and its figures (make_figures.py).
docs/           RESULTS.md, HPC_RUNBOOK.md, design plan, proposal, and docs/images/ (diagrams).
hpc/            cluster environment (hpc/env.sh) and official-evaluation jobs (hpc/jobs/).
scripts/        offline model smoke test (20 trials x 4 tasks).
envs/           the two conda environments.
patches/        MindLLM patches: batched generation, memory knobs, MPS support.
MindLLM/        upstream MindLLM (git submodule).
```

## 5. Running the service

- **Deployed control plane:** [`deploy/homelab/README.md`](deploy/homelab/README.md) (Kafka, the three
  Spark jobs, retry relay, review app, static site in Docker; no GPU).
- **GPU worker:** [`deploy/mac/README.md`](deploy/mac/README.md) (real MindLLM on Apple Silicon, joined
  to the same Kafka over the tailnet, auto-starts at login).
- **Dry run:** `docker compose -f deploy/homelab/docker-compose.yml --profile demo worker-dry-run` gives
  fake CPU drafts for plumbing tests.
- **Demo site:** `python -m http.server -d demo/site 8000`, then open <http://localhost:8000>.
- **Review app:** `sbatch hpc/run_review_app.sbatch` serves it with the real model; the log prints the
  link and the SSH tunnel.

## 6. Reproducing the results

Every number in §2 comes from a script in `bench/` and is checked by the accounting gate. The committed
`bench/out/` keeps the small evidence (`summary.json`, per-step `accounting.json`, figures); a run also
writes the raw replay logs, service logs and Delta snapshots locally.

### 6.1 Prerequisites

A SLURM cluster with one GPU (≥ 24 GB), Java 21, and the two conda environments:

- `mindllm`: torch 2.2.2, MindLLM requirements, `confluent-kafka`;
- `neurostream-spark`: Spark 4.0.1, `delta-spark` 4.0.0, `deltalake`, `confluent-kafka`.

```bash
conda env create -f envs/mindllm.yml
conda env create -f envs/neurostream-spark.yml

git clone --recursive git@github.com:discostrangler/NeuroStream.git && cd NeuroStream
git -C MindLLM apply ../patches/mindllm-generate_batched.patch ../patches/mindllm-memory-knobs.patch \
                     ../patches/mindllm-mps.patch
```

Kafka 4.1 goes in `tools/kafka/`. The MindLLM checkpoint, Vicuna-7B and the NSD files go in `data/`,
symlinked as `MindLLM/data` (see [`docs/HPC_RUNBOOK.md`](docs/HPC_RUNBOOK.md)). All cluster-specific
settings (`PY_GEN`, `PY_SPARK`, Java, Kafka ports) live in [`hpc/env.sh`](hpc/env.sh); submit every
sbatch file **from the repository root** and set the `#SBATCH --account/--partition` lines to your own
allocation. One-time preparation of the scan store and prompts:

```bash
source hpc/env.sh
$PY_GEN pipeline/prepare_scans.py      # packs store/scans + items/references
sbatch bench/run_build_prompts.sbatch  # builds store/prompts.pkl
```

### 6.2 Result → command → output

| Result | Command | Compare |
|---|---|---|
| §2.1 batching, §2.5 quality | `sbatch bench/run_model_bench.sbatch` | `bench/out/h100/batching.csv`, `parity.json`, `quality.json` |
| METEOR + SPICE rescore | `sbatch bench/run_score.sbatch` | updated `quality.json` (needs `COCOEVAL_SHIM`) |
| §2.2 full pipeline, one GPU | `sbatch bench/run_pipeline_bench.sbatch --out bench/out/pipeline_h100_v2 --standalone bench/out/h100/quality_items.parquet --configs 1x1,8x1,16x1,32x1,16x2 --cap-n 2000 --load-s 120 --strict` | `summary.json` + per-step `accounting.json` |
| §2.3 two GPUs | `sbatch --gres=gpu:2 bench/run_pipeline_bench.sbatch --out bench/out/pipeline_h100_2gpu --gpus 2 --configs 32x1,32x2,64x2 --cap-n 4000 --load-s 120 --bursts 1000 5000 10000 --steps capacity load bursts --strict` | `summary.json` + per-step `accounting.json` |
| §2.4 reliability + Spark ceiling | `sbatch bench/run_cpu_validation.sbatch` | `runs/events_*/result.json` (committed copy: `bench/out/failure_tests/`) and `bench/out/spark_ceiling_v2/summary.json` |
| figures | `$PY_GEN bench/plots.py --model bench/out/h100 --pipeline bench/out/pipeline_h100_v2 --out bench/out/pipeline_h100_v2/figures` | the PNGs used above |
| demo recording | `sbatch --gres=gpu:1 events/run_record_demo.sbatch` | `demo/recorded_events/`, then `events/export_workflow.py` |
| review workflow | `sbatch --gres=gpu:1 events/run_record_demo.sbatch --review --out demo/recorded_events_review` | review + `learn.json` in the run dir |

Cheap checks before spending GPU time:

```bash
# exact pipeline configuration on CPU, fake drafts (a few minutes)
sbatch bench/run_pipeline_bench.sbatch --out bench/out/check --dry-run 0.1 --configs 4x1 --strict

# demo recording on CPU, placeholder model
sbatch events/run_record_demo.sbatch --dry-run 0.3 --out demo/recorded_events_dry
```

A run is valid only if its accounting gate passes: every request ends as exactly one report or one
dead-letter, with no duplicates and no broken causation chain. The `summary.json` files hold the exact
settings and measured rates behind each table; the per-step `accounting.json` files are the pass/fail
receipts.

### 6.3 Generation-memory benches

```bash
sbatch bench/run_encoder_chunk_gpu.sbatch
sbatch bench/run_last_logits_gpu.sbatch
sbatch bench/run_alloc_gpu.sbatch
sbatch bench/run_kvquant_gpu.sbatch      # KV cache needs HIQ_SERVE
```

## 7. Limitations

- **Simulated arrivals.** Uploads are historical NSD trials replayed at controlled rates, not scanner
  output, so burst and load results are controlled experiments, not a deployment trace.
- **Single trials.** Each request carries one scan, as a real stream would. MindLLM's published numbers
  average the ~3 repeats of each image (`group_by_coco: true` in its config), so our quality numbers
  are not directly comparable to the paper's.
- **Two GPUs, one node.** Capacity is measured on one and two H100s in one node; more GPUs, several
  nodes and network-attached storage are not tested.
- **Research prototype, not a medical device.** NSD subjects look at photographs; there are no patients
  and no clinical ground truth.
- **No end-to-end transaction.** Exactly one report per study comes from idempotency at every step plus
  the accounting gate, not from one distributed transaction. A bug that breaks an assumption could still
  produce a duplicate, which the gate would report.

## 8. Contributions

| Member | Module | What they built (files) |
|---|---|---|
| Shashwat Saket | Event pipeline core | Event envelope and schemas, Spark validator, orchestrator and state machine, retry relay and dead-letter queue (`events/envelope.py`, `schemas/`, `events/validator.py`, `events/orchestrator.py`, `events/statemachine.py`, `events/retry_relay.py`) |
| Akshat Mishra | Model integration | MindLLM generator, batched-generation patch, wiring the real model into the pipeline, multi-GPU scaling and model benchmarks (`pipeline/generator.py`, `patches/`, `bench/model_bench.py`, `bench/mgpu_gate.py`) |
| Shashwat Roy | GPU workers | Worker service, subject-aware micro-batching, generation memory optimisations: KV-cache quantisation, encoder chunking, last-position logits (`events/worker.py`, `events/batch_window.py`, `pipeline/kvquant.py`, `bench/*_gpu.py`) |
| Anushk Pandey | Data and infrastructure | Dataset audit and scan preparation, Kafka setup and upload producers, HPC environment and SLURM jobs, official evaluation, homelab and Apple-Silicon MPS deployment (`pipeline/prepare_scans.py`, `pipeline/uploads.py`, `pipeline/replay.py`, `kafka/`, `hpc/`, `deploy/homelab/`, `deploy/mac/`) |
| Dipesh Kumar | Storage and monitoring | Delta lake writer, results sink, accounting, dashboard, failure-injection tests (`events/lake_writer.py`, `pipeline/results_sink.py`, `pipeline/accounting.py`, `pipeline/dashboard/`, `pipeline/failure_tests.py`) |

Built on [MindLLM](https://github.com/Graph-and-Geometric-Learning/MindLLM) and the
[Natural Scenes Dataset](https://naturalscenesdataset.org/).
