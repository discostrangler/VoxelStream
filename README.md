# NeuroStream: streaming fMRI-to-text drafts with Kafka, Spark and MindLLM

NeuroStream turns brain scans into text drafts as a streaming service. A study (one fMRI scan plus a
request such as "describe what the subject saw" or "answer this question about it") is uploaded,
checked, queued, sent to a GPU worker running **MindLLM** (an fMRI encoder in front of Vicuna-7B), and
the draft is stored in **Delta Lake** for review. Every step is an event on **Kafka**; validation,
orchestration and storage are **Spark Structured Streaming** jobs. Uploads are replayed from the
**Natural Scenes Dataset** (NSD) test split: 21,118 single-trial scans from 8 subjects, 64,351 requests
over 4 tasks.

NYU Big Data final project, fall 2026. Proposal: [`docs/FINAL_PROJECT_PROPOSAL.pdf`](docs/FINAL_PROJECT_PROPOSAL.pdf).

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

![NeuroStream as-built architecture](docs/images/architecture.png)

Rendered above: [`docs/images/architecture.png`](docs/images/architecture.png) (SVG and PDF
alongside; source: [`docs/plot_asbuilt_architecture.py`](docs/plot_asbuilt_architecture.py)).

- **One envelope for every event** (`events/envelope.py`): deterministic `event_id`, `request_id` as the
  Kafka key (all events of a study share a partition, so they arrive in order), `causation_id` linking
  each event to its cause, JSON Schemas in `schemas/`.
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

### Deployment

- **Homelab control plane** (`deploy/homelab/`): Kafka, the three Spark jobs, the retry relay, the review
  app and the static site in Docker. It has no GPU and no worker: the Mac is the only consumer of
  `draft.jobs`.
- **GPU worker** (`deploy/mac/`): the real MindLLM worker on Apple Silicon (MPS), joined to the same
  Kafka over the tailnet. It auto-starts at login and survives reboots.
- **Local dry run** (`--profile demo worker-dry-run`): fake drafts on CPU, for plumbing tests only.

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
docs/           RESULTS.md, HPC_RUNBOOK.md, design plan, proposal, and docs/images/ (all diagrams).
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
  output.
- **Single trials.** Each request carries one scan, as a real stream would. MindLLM's published numbers
  average the ~3 repeats of each image (`group_by_coco: true` in its config), so our quality numbers
  are not directly comparable to the paper's.
- **Two GPUs, one node.** Capacity is measured on one and two H100s in one node; more GPUs or several
  nodes are not tested.
- **Not a clinical system.** NSD subjects look at photos. The "hospital" framing is the scenario the
  pipeline was designed for, not a claim about medical use.

## 8. Team

| | |
|---|---|
| Shashwat Saket | streaming pipeline: Kafka/Spark event model, validator, orchestrator, workers, lake, failure tests, demo site; human review stage and review app; generation memory experiments (KV-cache quantization, encoder chunking, last-position logits) |
| Anushk Pandey | project plan, HPC runbook, dataset audit, official-evaluation go/no-go incl. METEOR/SPICE on the cluster, architecture |
| Akshat Mishra | pipeline fixes, batched generation, real-model integration, benchmarks and results, final repository |
| Dipesh Kumar | |
| Shashwat Roy | subject-aware GPU micro-batching for the event-driven worker (`feat/subject-aware-batching`) |

Built on [MindLLM](https://github.com/Graph-and-Geometric-Learning/MindLLM) and the
[Natural Scenes Dataset](https://naturalscenesdataset.org/).
