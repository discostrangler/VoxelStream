# NeuroStream: streaming fMRI-to-text drafts with Kafka, Spark and MindLLM

NeuroStream turns brain scans into text drafts as a streaming service. A study (one fMRI scan plus a
request such as "describe what the subject saw" or "answer this question about it") is uploaded,
checked, queued, sent to a GPU worker running **MindLLM** (an fMRI encoder in front of Vicuna-7B), and
the draft is stored in **Delta Lake** for review. Every step is an event on **Kafka**; validation,
orchestration and storage are **Spark Structured Streaming** jobs. Uploads are replayed from the
**Natural Scenes Dataset** (NSD) test split: 21,118 single-trial scans from 8 subjects, 64,351 requests
over 4 tasks.

NYU Big Data final project, fall 2026. Proposal: [`FINAL_PROJECT_PROPOSAL.pdf`](FINAL_PROJECT_PROPOSAL.pdf).

### Headline results (real model, full pipeline, NVIDIA H100s)

| | |
|---|---|
| Throughput through the whole pipeline | **~40 reports/s on one H100, ~95 on two** (≈ 340 k studies/hour); one GPU is 5× the unbatched pipeline |
| Latency, upload → stored report | median **~20 s** up to the measured capacity, p95 < 30 s |
| Pipeline vs model alone | **1,550 / 1,550 drafts identical** (8 subjects × 4 tasks) |
| Reliability | 12 / 12 benchmark steps and 6 / 6 failure scenarios pass: every request ends as exactly one report or one dead-letter |
| Does the model read the scan? | yes for captions (CIDEr 0.43 vs 0.07 with another trial's scan) and QA (49% vs 30%); **no** for A-OKVQA |

![capacity](bench/out/pipeline_h100_v2/figures/2_capacity_by_config.png)

---

## 1. Architecture

```mermaid
flowchart LR
  R["replay.py<br/>hospital uploads"] -->|uploads| V["validator<br/>(Spark)"]
  V -->|"StudyUploaded<br/>StudyValidated / Rejected"| E[("study.events<br/>event log")]
  E --> O["orchestrator<br/>(Spark, stateful)"]
  O -->|DraftRequested| J[("draft.jobs")]
  O -->|"retry with backoff"| RT[("draft.retry.5s / 30s")]
  RT --> RL["retry relay"] --> J
  O -->|latest state| S[("study.state<br/>compacted")]
  O -->|"refused / dead"| Q[("study.dlq")]
  J --> W["GPU workers<br/>MindLLM, batched"]
  S -. idempotency .-> W
  W -->|"DraftStarted<br/>DraftGenerated / Failed"| E
  E --> L["lake writer<br/>(Spark)"]
  L -->|DraftStored| E
  L --> D[("Delta Lake<br/>reports · events · study_status<br/>dead_letters · dlq")]
```

- **One envelope for every event** (`events/envelope.py`): deterministic `event_id`, `request_id` as the
  Kafka key (all events of a study share a partition, so they arrive in order), `causation_id` linking
  each event to its cause, JSON Schemas in `events/schemas/`.
- **The orchestrator owns the lifecycle.** A state machine (`events/statemachine.py`) runs per study in
  Spark's `applyInPandasWithState`: UPLOADED → VALIDATED → QUEUED → GENERATING → GENERATED → COMPLETED,
  with RETRY_WAIT and DEAD. Illegal or duplicate events are refused to the DLQ, not applied.
- **Workers are idempotent.** Before generating, a worker checks the compacted `study.state` topic and
  skips studies that are already done; it commits its Kafka offset only after the draft is published.
- **Exactly one report per study.** The lake writer MERGEs on `request_id`; a draft delivered twice
  increments `n_deliveries` instead of adding a row. Writing the report publishes `DraftStored`, which
  is what completes the study.
- **Accounting is the pass/fail gate** (`events/accounting.py`): every request must end as a report or a
  dead-letter, with no duplicates, no broken causation chains and no study split across partitions.

The architecture planned in the proposal (MinIO, Streamlit) is in
[`docs/figures/planned_architecture.png`](docs/figures/planned_architecture.png). As built, the object
store is the cluster's shared filesystem and the dashboard is a static site (`demo/site/`).

## 2. Results

Everything below was measured on the NYU Torch cluster on NVIDIA H100 80GB GPUs (one, except §2.3), and is reproducible from
the files in `bench/out/`. The full write-up, with every number and how it was obtained, is
[`docs/RESULTS.md`](docs/RESULTS.md).

### 2.1 Batching the model

MindLLM's own `generate()` loops one item at a time, and a padded batch would continue from padding. We
added `generate_batched` (left-padded rows, one `lm.generate`) and per-subject batching (the fMRI
encoder handles one subject per pass).

| batch | 1 | 2 | 4 | 8 | 16 | 32 | 64 |
|---|---|---|---|---|---|---|---|
| drafts/s | 7.2 | 10.4 | 16.6 | 26.4 | 41.5 | 53.4 | 64.2 |
| GPU memory | 13.5 GiB | 13.7 | 14.0 | 14.6 | 15.9 | 18.4 | 23.5 |

At batch 1 the drafts are identical to the original code (64/64). Larger batches agree on 91–95% of
drafts; the rest differ through bf16 rounding with padding.

![batching](bench/out/pipeline_h100_v2/figures/1_batching_model_alone.png)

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

- Two worker processes on one GPU do not help: one batched worker already keeps it busy.
- Load sweep, 120 s at a constant rate: median 19.7 / 20.8 / 28.4 s at 0.5× / 1× / 1.5× capacity. At
  1.5× the backlog grows for the whole run.
- Bursts of 100 / 1,000 / 5,000 requests drain in 23 / 37 / 127 s (5,000 at 39.4 reports/s).

![load](bench/out/pipeline_h100_v2/figures/3_load_sweep.png)

Under load most of a request's time is the wait for a GPU; when the GPU keeps up, the largest part is
storing the report (Delta micro-batches, 7–13 s median).

![stages](bench/out/pipeline_h100_v2/figures/4_stage_breakdown.png)

### 2.3 Two GPUs (`bench/out/pipeline_h100_2gpu/`)

One worker per GPU, both reading the same Kafka topic (it has 4 partitions, so up to 4 workers share it
without changes). Bursts of 4,000 requests, same job for both GPU counts:

| config | drafts generated/s | reports stored/s | upload → stored p50 / p95 | GPU busy while generating |
|---|---|---|---|---|
| batch 32, 1 GPU | 43.8 | 37.5 | 60 s / 107 s | 89% / idle |
| batch 32, 2 GPUs | 84.6 | 66.4 | 44 s / 60 s | 91% / 88% |
| batch 64, 2 GPUs | 103.1 | 72.9 | 37 s / 55 s | 90% / 89% |

- Generation scales 1.93× with the second GPU.
- With 2 GPUs at batch 64, the pipeline **sustains ~94 reports/s**: a 10,000-request burst drained at
  93.3/s, and a steady 109/s for 120 s was stored at 93.7/s, median 26 s from upload to report.
- That is close to the most Spark/Delta stored with fake instant workers (~110 reports/s,
  `bench/out/spark_ceiling_v2/`). The lake writer, not the GPUs, is the next limit: a third GPU would
  mostly add queueing in front of it. (Not measured: the cluster allows 2 GPUs per user.)

![two GPUs](bench/out/pipeline_h100_2gpu/figures/2_capacity_by_config.png)

### 2.4 Reliability (`bench/out/failure_tests/`)

Six fault scenarios, 300 requests each, with fake workers on CPU; each run must pass the accounting gate.

| scenario | original code | fixed |
|---|---|---|
| GPU worker killed mid-stream | ✅ | ✅ |
| worker crashes after publishing, before committing | ✅ | ✅ |
| scan file removed for 15 s | ❌ 5 studies stuck | ✅ |
| validator (Spark) restart | ✅ | ✅ |
| orchestrator (Spark) restart | ❌ 9 stuck, 23 wasted GPU drafts | ✅ 0 stuck, 5 wasted |
| forged / malformed events injected | ✅ | ✅ |

### 2.5 Quality, and whether the model uses the scan

The control gives the model **another trial's scan** from the same subject with the same prompt. If the
model reads the scan, quality should drop. 8 subjects × 4 tasks × 50 single-trial scans, 95% bootstrap
CI on the paired difference:

| task | metric | own scan | another scan | difference (95% CI) |
|---|---|---|---|---|
| COCO caption | CIDEr | 0.431 | 0.073 | +0.357 (+0.298, +0.418) |
| COCO QA | accuracy | 49.2% | 30.2% | +19.0 pts (+14.0, +24.0) |
| COCO caption of the *previous* image | CIDEr | 0.081 | 0.073 | +0.008 (−0.012, +0.028) |
| A-OKVQA (multiple choice) | accuracy | 41.2% | 40.5% | +0.7 pts (−3.3, +4.5) |

All five COCO caption metrics (METEOR and SPICE scored with the setup from the team's official-evaluation
go/no-go), own scan vs another scan, 95% CI of the difference:

| caption task | BLEU-4 | ROUGE-L | METEOR | CIDEr | SPICE |
|---|---|---|---|---|---|
| this image | 0.083 vs 0.017 (+0.047, +0.085) | 0.429 vs 0.317 (+0.095, +0.130) | 0.172 vs 0.098 (+0.063, +0.085) | 0.431 vs 0.073 (+0.298, +0.418) | 0.090 vs 0.023 (+0.057, +0.078) |
| previous image | 0.024 vs 0.023 (−0.009, +0.009) | 0.322 vs 0.325 (−0.011, +0.005) | 0.112 vs 0.113 (−0.006, +0.004) | 0.081 vs 0.073 (−0.012, +0.028) | 0.029 vs 0.029 (−0.005, +0.004) |

A-OKVQA answers do not change for 68% of items when the scan is swapped: the model answers from the
question. Subject 8 is weaker than the others on every task.

![quality](bench/out/pipeline_h100_v2/figures/5_quality_wrong_study_control.png)

## 3. What we fixed in the original pipeline

The final code is the team's streaming pipeline plus these fixes (each with a test or a re-run, details in
[`docs/RESULTS.md`](docs/RESULTS.md) §1; `git log -p` shows every change from the original snapshot):

1. **Events of one study landed on different partitions.** Python producers (librdkafka, CRC32) and
   Spark (Java, murmur2) hash keys differently, so events could overtake each other. All producers now
   use `murmur2_random`.
2. **Retries that failed at the scan fetch were stranded** in RETRY_WAIT. Fixed in the state machine,
   with a regression test.
3. **`--batch-size` never batched the GPU** (see 2.1).
4. **A GPU worker took 12 minutes to start** (MindLLM builds 1.7 M instruction records to serve 64 k).
   Prompts are now built once (`store/prompts.pkl`), checked identical, and a worker starts in seconds.
5. **The lake writer stored reports after two full-table MERGEs.** Reports go first now: generated →
   stored median 19.4 → 6.0 s.
6. **Accounting crashed** on a Delta table during its first commit.

## 4. Repository layout

```text
events/         the event-driven pipeline: envelope + schemas, validator, orchestrator, state machine,
                retry relay, GPU worker, lake writer, accounting, failure tests (+ tests/)
pipeline/       shared pieces (Kafka config, scan store, MindLLM loader + batching, replay) and the
                first-generation queue pipeline the demo recording uses
bench/          experiments: model_bench.py (parity, batching, quality), pipeline_bench.py (capacity,
                load, bursts, parity), plots.py, sbatch files
bench/out/      every result shown above: h100/ (model alone), pipeline_h100_v2/ (full pipeline), pipeline_h100_2gpu/ (two GPUs),
                failure_tests/{original,fixed}/, spark_ceiling_*/ (Spark-only ceiling), logs
demo/           presentation site (demo/site/index.html) and the scripts that record and export a run
kafka/          single-node KRaft broker: config, start/stop, topic creation
spark/          Spark + Delta smoke check
scripts/        offline model smoke test (20 trials × 4 tasks)
hpc/jobs/       the official-evaluation go/no-go on Torch (METEOR/SPICE recipe)
docs/           RESULTS.md, plan, HPC runbook
envs/           the two conda environments
MindLLM/        upstream MindLLM (git submodule); patches/ adds generate_batched to it
```

## 5. Running it

Requirements: a SLURM cluster with one GPU (≥ 24 GB), Java 21, and two conda environments
(`conda env create -f envs/mindllm.yml`, `conda env create -f envs/neurostream-spark.yml`):

- `mindllm`: torch 2.2.2, the MindLLM requirements, `confluent-kafka`;
- `neurostream-spark`: Spark 4.0.1, `delta-spark` 4.0.0, `deltalake`, `confluent-kafka`.

Get the code with MindLLM and our batching patch:

```bash
git clone --recursive git@github.com:discostrangler/NeuroStream.git && cd NeuroStream
git -C MindLLM apply ../patches/mindllm-generate_batched.patch
```

Kafka 4.1 goes in `tools/kafka/`. Data: the MindLLM checkpoint, Vicuna-7B, and the NSD files from
the MindLLM Hugging Face repo go in `data/`, symlinked as `MindLLM/data` (see `docs/HPC_RUNBOOK.md`).

All cluster-specific settings (the two Python interpreters (`PY_GEN`, `PY_SPARK`), Java, Kafka ports) live in
[`hpc/env.sh`](hpc/env.sh); every script sources it and finds the repository from its own location.
Submit every sbatch file **from the repository root**, and set the `#SBATCH --account/--partition`
lines to your own allocation.

```bash
# once: pack the test scans (read-only, sha256 per scan) and the request catalogue, then the prompts
source hpc/env.sh && $PY_GEN pipeline/prepare_scans.py
sbatch bench/run_build_prompts.sbatch

# CPU only: unit tests, the six failure scenarios, the Spark-only ceiling
sbatch bench/run_cpu_validation.sbatch

# GPU: the model alone (parity, batching, quality + wrong-scan control)
sbatch bench/run_model_bench.sbatch
sbatch bench/run_score.sbatch                  # re-score saved drafts, adds METEOR + SPICE (CPU; needs
                                               # COCOEVAL_SHIM: a writable pycocoevalcap copy with the
                                               # Stanford CoreNLP jars SPICE downloads on first use)

# GPU: the full pipeline. Check the exact configuration on CPU first (--dry-run), then for real
sbatch bench/run_pipeline_bench.sbatch --out bench/out/check --dry-run 0.1 --configs 4x1 --strict
sbatch bench/run_pipeline_bench.sbatch --out bench/out/pipeline_h100_v2 \
    --standalone bench/out/h100/quality_items.parquet \
    --configs 1x1,8x1,16x1,32x1,16x2 --cap-n 2000 --load-s 120 --strict
sbatch --gres=gpu:2 bench/run_pipeline_bench.sbatch --out bench/out/pipeline_h100_2gpu --gpus 2 \
    --configs 32x1,32x2,64x2 --cap-n 4000 --load-s 120 --bursts 1000 5000 10000 --steps capacity load bursts --strict

# figures from saved results (no re-running)
$PY_GEN bench/plots.py --model bench/out/h100 --pipeline bench/out/pipeline_h100_v2 --out bench/out/pipeline_h100_v2/figures

# demo: record a run with the real model and export it for the site, then serve the site
sbatch --gres=gpu:1 demo/run_record.sbatch
python -m http.server -d demo/site 8000         # http://localhost:8000
```

### Subject-aware micro-batching

The event-driven worker can wait briefly for more requests from the same subject. With
`--coalesce-ms 25`, it drains already available messages, then polls until a subject can fill a GPU pass,
the 25 ms collection window expires, or it reaches `--poll-size`. MindLLM still runs one subject per pass.
Set `--coalesce-ms 0` to measure the same policy with no additional wait. Omitting the flag uses the
original Kafka poll.

To compare 0 ms and 25 ms on Torch, run these benchmarks one at a time. They use the same GPU batch size,
traffic mix, and offered rates (10, 20, and 30 requests/s). Compare `batching.mean_requests_per_pass`,
`throughput.e2e_reports_per_s`, and `latency_s.upload_to_stored.p95` in the two summaries.

```bash
sbatch bench/run_pipeline_bench.sbatch --out bench/out/coalesce_0 --configs 8x1 --steps capacity load \
    --cap-n 500 --load-s 30 --load-base-rate 20 --coalesce-ms 0 --strict
sbatch bench/run_pipeline_bench.sbatch --out bench/out/coalesce_25 --configs 8x1 --steps capacity load \
    --cap-n 500 --load-s 30 --load-base-rate 20 --coalesce-ms 25 --strict
```

### Delta Lake compaction benchmark

On a CPU node, use the completed `events` Delta table from a pipeline replay. A 5,000–10,000-request
run is a good starting point. Run the command after the pipeline stops and before the next benchmark
resets the lake. It uses the existing `neurostream-spark` Python environment.

```bash
source hpc/env.sh
"$PY_SPARK" bench/compact_delta.py --table "$NS_LAKE/events" \
    --out bench/out/delta_compaction/summary.json --repeats 10
```

The benchmark runs Delta `OPTIMIZE` through Delta-rs on a temporary copy and compares the before and
after snapshots using an event count grouped by type and minute. It warms both snapshots, alternates
the query order, and checks that every query returns the same counts. Disk space for the copy and its
compacted files is needed beside the output JSON. The temporary copy is deleted when the benchmark ends.

Report the **active file count and bytes**, **median query time before and after**, and **compaction
time** from the JSON. Query timings cover Delta-rs/PyArrow reads and aggregation, with the snapshots
already loaded. They measure storage and read performance in this benchmark. For a local check using
synthetic Delta files, run `"$PY_SPARK" bench/tests/test_compact_delta.py`.

## 6. Limitations

- **Simulated arrivals.** Uploads are historical NSD trials replayed at controlled rates, not scanner
  output.
- **Single trials.** Each request carries one scan, as a real stream would. MindLLM's published numbers
  average the ~3 repeats of each image (`group_by_coco: true` in its config), so our quality numbers
  are not directly comparable to the paper's.
- **Two GPUs, one node.** Capacity is measured on one and two H100s in one node; more GPUs or several
  nodes are not tested.
- **Not a clinical system.** NSD subjects look at photos. The "hospital" framing is the scenario the
  pipeline was designed for, not a claim about medical use.

## 7. Team

| | |
|---|---|
| Shashwat Saket | streaming pipeline: Kafka/Spark event model, validator, orchestrator, workers, lake, failure tests, demo site |
| Anushk Pandey | project plan, HPC runbook, dataset audit, official-evaluation go/no-go incl. METEOR/SPICE on the cluster, architecture |
| Akshat Mishra | pipeline fixes, batched generation, real-model integration, benchmarks and results, final repository |
| Dipesh Kumar | |
| Shashwat Roy | subject-aware GPU micro-batching, Delta Lake compaction benchmarking, and validation |

Built on [MindLLM](https://github.com/Graph-and-Geometric-Learning/MindLLM) and the
[Natural Scenes Dataset](https://naturalscenesdataset.org/).
