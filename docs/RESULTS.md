# NeuroStream, improved: what changed and what we measured

This repository started as a snapshot of the team's streaming pipeline (2026-12-04). The first git commit is that original,
so `git log -p` shows every change. Large data is symlinked, not copied (`data/`, `tools/kafka`).

## 1. Bugs fixed

| # | Bug | Symptom in the original runs | Fix | Proof |
|---|---|---|---|---|
| 1 | Python producers (librdkafka, CRC32 partitioner) and Spark (Java, murmur2) put the same request_id on **different partitions** | 210/300 studies had events on 2 partitions; when the orchestrator lagged (restart) it applied `DraftStored` before `DraftGenerated` → 9 studies stuck in GENERATED, 23 duplicate GPU drafts | `PRODUCER_CONF = {"partitioner": "murmur2_random"}` on every Python producer (`pipeline/common.py`) | accounting now fails if any study is split: 0 in every run; orchestrator_restart passes (0 stuck, 5 duplicate drafts) |
| 2 | A retry that fails at the scan fetch sends `DraftFailed` without `DraftStarted`; the state machine ignored it in `RETRY_WAIT` | 5 studies stuck in RETRY_WAIT forever (scan_removed) | `events/statemachine.py` applies the current attempt's failure in RETRY_WAIT | new unit test fails on the old code, passes now; scan_removed passes |
| 3 | MindLLM's `generate()` loops one item at a time, and with mixed prompt lengths a batch continues from **padding** (right-padded) | `--batch-size` never batched the GPU | `MindLLM.generate_batched`: one `lm.generate`, rows re-packed left-padded; workers batch per subject (the encoder takes one subject per pass) | at batch 1 identical to the original on 64/64 drafts |
| 4 | A GPU worker took **12 min to start** (MindLLM builds 1.7 M instruction records to look up 64 k) | every restart / extra lane cost 12 min | `store/prompts.pkl` built once (`bench/build_prompts.py`); `Prompter` uses MindLLM's own `process_sample` + collator on it | 129/129 batches identical to MindLLM's dataset code; start 639 s → 0.1 s |
| 5 | Lake writer did the two full-table MERGEs before writing reports, so completion waited ~10 s per batch | generated → stored 12–19 s | reports + `DraftStored` first, parsed events cached, per-batch timing printed | Spark-only ceiling: generated→stored p50 19.4 → 6.0 s, upload→stored 33.8 → 14.2 s, 89 → 109 reports/s |
| 6 | `accounting.py` crashed when it read a Delta table mid-first-commit | seen only with a 1-second burst | treat a table that is not committed yet as empty | dry runs pass |

The scan manifest's paths were also repointed to this copy (they pointed at the original repository's store).

## 2. Robustness: the six failure scenarios (CPU, fake 0.2 s workers, 300 requests)

| scenario | original | fixed |
|---|---|---|
| worker killed mid-stream | ✅ | ✅ |
| worker crashes after publishing, before committing | ✅ | ✅ |
| scan file removed for 15 s | ❌ 5 stuck | ✅ |
| validator (Spark) restart | ✅ | ✅ |
| orchestrator (Spark) restart | ❌ 9 stuck, 9 rejected, 23 wasted GPU drafts | ✅ 0 stuck, 0 rejected, 5 wasted |
| forged / broken events injected | ✅ | ✅ |

Re-run after every pipeline change (`bench/run_cpu_validation.sbatch`). Run directories (logs, accounting, replay) in
`bench/out/failure_tests/original/` and `bench/out/failure_tests/fixed/`.

## 3. The model alone (one H100, `bench/out/h100/`)

Batching (128 requests of subject 1, catalogue task mix):

| batch | drafts/s | s per GPU pass (median) | GPU memory | identical to batch 1 |
|---|---|---|---|---|
| 1 | 7.2 | 0.18 | 13.5 GiB | 100% |
| 2 | 10.4 | 0.20 | 13.7 GiB | 95% |
| 4 | 16.6 | 0.24 | 14.0 GiB | 95% |
| 8 | 26.4 | 0.29 | 14.6 GiB | 93% |
| 16 | 41.5 | 0.38 | 15.9 GiB | 91% |
| 32 | 53.4 | 0.59 | 18.4 GiB | 92% |
| 64 | 64.2 | 1.00 | 23.5 GiB | 94% |

The few batched drafts that differ do so from bf16 rounding with padding, not a different prompt.

Quality and the wrong-study control (proposal §6): 8 subjects × 4 tasks × 50 items; the wrong-study
draft gives the model another trial of the same subject. Paired bootstrap CI on (own − wrong):

| task | metric | own scan | wrong scan | gap (95% CI) | reads the scan? |
|---|---|---|---|---|---|
| coco-caption | CIDEr | 0.431 | 0.073 | +0.357 (+0.298, +0.418) | yes |
| coco-qa | accuracy | 49.2% | 30.2% | +19.0 pts (+14.0, +24.0) | yes |
| coco-caption-previous | CIDEr | 0.081 | 0.073 | +0.008 (−0.012, +0.028) | no |
| a-okvqa | accuracy | 41.2% | 40.5% | +0.7 pts (−3.3, +4.5) | no |

All five COCO caption metrics (METEOR and SPICE scored with the setup from the team's official-evaluation
go/no-go), own scan vs another scan, 95% CI of the difference:

| caption task | BLEU-4 | ROUGE-L | METEOR | CIDEr | SPICE |
|---|---|---|---|---|---|
| this image | 0.083 vs 0.017 (+0.047, +0.085) | 0.429 vs 0.317 (+0.095, +0.130) | 0.172 vs 0.098 (+0.063, +0.085) | 0.431 vs 0.073 (+0.298, +0.418) | 0.090 vs 0.023 (+0.057, +0.078) |
| previous image | 0.024 vs 0.023 (−0.009, +0.009) | 0.322 vs 0.325 (−0.011, +0.005) | 0.112 vs 0.113 (−0.006, +0.004) | 0.081 vs 0.073 (−0.012, +0.028) | 0.029 vs 0.029 (−0.005, +0.004) |

- The 20-item smoke test had concluded 3 of 4 tasks fail; at n = 400 **coco-qa clearly uses the scan**.
- coco-caption-previous asks about the image *before* the scanned one, which a single trial should not
  contain: null is the expected result. a-okvqa answers do not change for 68% of items when the scan is
  swapped: the model answers from the question.
- **Subject 8 is an outlier**: caption CIDEr 0.09 (others 0.38–0.61), QA 32% (others 44–56%).

## 4. The full pipeline with the real model

One H100, one job (SLURM 25920697, 36 min): Kafka, the Spark validator, orchestrator and lake writer, the
retry relay, and MindLLM workers all running together. Results in `bench/out/pipeline_h100_v2/`
(`summary.json`, per-step `events.parquet`, figures in `figures/`). **All 12 steps PASS the accounting
gate**: every request ends as a stored report, 0 duplicate reports, 0 wasted GPU drafts, 0 studies split
across partitions, 0 broken causation links.

**Parity (the plan's pass condition).** 1,550 test trials (all 8 subjects, all 4 tasks), sent through
Kafka at batch size 1: **1,550 / 1,550 drafts identical** to the model run on its own.

**Capacity** (burst of 2,000 requests, mixed subjects):

| batch × lanes | drafts generated/s | reports stored/s | upload → stored p50 / p95 |
|---|---|---|---|
| 1 × 1 | 6.9 | 6.5 | 150 s / 291 s |
| 8 × 1 | 20.1 | 17.7 | 62 s / 105 s |
| 16 × 1 | 31.3 | 25.6 | 42 s / 78 s |
| **32 × 1** | **43.0** | **32.8** | 45 s / 61 s |
| 16 × 2 | 33.5 | 28.2 | 43 s / 71 s |

- The pipeline reaches the model-alone rate: b32 generates 43.0 drafts/s through Kafka against 53.4 for
  the model alone (§3), and b16 31.3 against 41.5. The rates here include the first ~10 s before any
  draft is made (validation, first poll).
- **Two worker lanes on one GPU do not help** (16×2 ≈ 16×1): one batched lane already keeps the GPU busy.
  More throughput needs bigger batches or more GPUs, not more processes.
- Throughput is 5× the unbatched pipeline (32.8 vs 6.5 reports/s).

**Load sweep** (120 s at a constant rate, × the best capacity, 32.8/s):

| offered load | requests | upload → stored p50 / p95 / max | queue wait p50 |
|---|---|---|---|
| 0.5× (16.4/s) | 1,966 | 19.7 / 27.5 / 32.3 s | 5.1 s |
| 1.0× (32.8/s) | 3,934 | 20.8 / 29.7 / 37.3 s | 5.3 s |
| 1.5× (49.2/s) | 5,901 | 28.4 / 37.0 / 41.4 s | 8.7 s |

At 1.5× the backlog grows over the run (`3_load_sweep.png`), and latency is still bounded only because
the run is 120 s; a longer run at 1.5× would grow without limit. Burst capacity measured over 2,000
requests understates the steady rate (startup is amortised in a longer run: the 5,000 burst ran at 39.4
reports/s), so 1.0× here sits below the true limit.

**Bursts** (all at once, b32):

| burst | reports stored/s | upload → stored p50 / p95 |
|---|---|---|
| 100 | 4.3 | 12.7 / 23.3 s |
| 1,000 | 27.2 | 24.6 / 36.8 s |
| 5,000 | 39.4 | 68.2 / 127.0 s |

**Where the time goes** (`4_stage_breakdown.png`). Validation ~1.5 s and generation 1–6 s per
request in every run. Under load the largest part is the wait for a GPU worker; when the GPU keeps up
(load ≤ 1×, small bursts) the largest part is **storing the report** (Spark/Delta, p50 7–13 s): the lake
writer commits in micro-batches every few seconds, which is the sawtooth in the queue-depth plot. That is
the next thing to speed up if latency matters more than throughput.

**Capacity math for the proposal (Table 1).** Measured, one H100: ~40 reports/s sustained end to end at
batch 32, i.e. ~140 k studies/hour. Medians stay ~20 s at up to the measured capacity.

## 5. Two GPUs

SLURM 25943891 (21 min, one node, 2 × H100), results in `bench/out/pipeline_h100_2gpu/`, GPU utilization
per second in `bench/out/gpu_util_25943891.csv`. Workers are pinned one per GPU (`--gpus 2`,
`CUDA_VISIBLE_DEVICES` round-robin). Validated first on CPU (25943877) and with a short real run
(25943878), gated on the second GPU doing work (`bench/mgpu_gate.py`: 1.79×, both GPUs busy).
**All 9 steps PASS the accounting gate.**

| config (burst of 4,000) | drafts generated/s | reports stored/s | upload → stored p50 / p95 | GPU busy while generating |
|---|---|---|---|---|
| batch 32, 1 GPU | 43.8 | 37.5 | 60.2 / 106.5 s | 89% / idle |
| batch 32, 2 GPUs | 84.6 | 66.4 | 44.1 / 60.2 s | 91% / 88% |
| batch 64, 2 GPUs | 103.1 | 72.9 | 36.6 / 54.9 s | 90% / 89% |

Generating the 4,000 drafts took 91 s on one GPU and 44 s on two (2.07× in the steady part; 1.93×
including the start of the burst).

Load sweep at batch 64 on 2 GPUs (× 72.9/s, 120 s each):

| offered | requests | stored/s | upload → stored p50 / p95 | queue wait p50 |
|---|---|---|---|---|
| 0.5× (36.5/s) | 4,374 | 31.8 | 18.1 / 25.6 s | 5.1 s |
| 1.0× (72.9/s) | 8,748 | 62.4 | 21.3 / 28.8 s | 6.2 s |
| 1.5× (109.4/s) | 13,123 | 93.7 | 25.9 / 33.8 s | 7.8 s |

Bursts: 1,000 / 5,000 / 10,000 requests stored at 41.4 / 86.1 / 93.3 reports/s, p50 24 / 49 / 64 s.

- The capacity measured on a 4,000 burst (72.9/s) understates the sustained rate, as with one GPU:
  1.5× of it was absorbed with a bounded queue, and the 10,000 burst drained at 93.3/s. Sustained
  ≈ 94 reports/s on two GPUs, 2.4× the one-GPU 39.4/s (which was batch 32).
- At ~94/s the pipeline is within ~15% of the Spark/Delta ceiling measured with instant fake workers
  (~110/s, §1 row 5). Generation ran at ~109 drafts/s during the 10,000 burst while storage ran at ~93:
  the lake writer is the next limit. Not measured beyond 2 GPUs (cluster limit: 2 GPUs per user).


## 6. Generation memory experiments (one L40S, Shashwat Saket)

GPU memory was capped at 24 GiB in software to imitate a smaller card; all on an NVIDIA L40S, so the drafts/s
are not comparable to the H100 numbers above. 1,536 requests (768 captions, 512 COCO-QA, 256 A-OKVQA), batch 32.
Every knob is **off by default** (`hpc/env.sh` lists them); the published runs above used none of them.

| knob (SLURM job, results) | drafts/s | peak GiB | caption CIDEr | COCO-QA / A-OKVQA | effect |
|---|---|---|---|---|---|
| none (25966669) | 33.7 | 18.8 | 0.429 | 48.0% / 50.0% | baseline |
| fMRI encoder in chunks of 8 (25969487, `bench/out/encoder_chunk_gpu/`) | 34.0 | 18.8 | 0.427 | 48.2% / 50.0% | encoder peak at batch 128: 20.2 → 1.4 GiB |
| prefill logits for the last position only (25971625, `bench/out/last_logits_gpu/`) | 34.3 | 18.0 | 0.427 | 48.2% / 50.0% | drafts identical with it on and off |
| `expandable_segments` allocator (25975421, `bench/out/alloc_gpu/`) | — | — | — | — | largest batch under the cap: 64 → 96 (fp) |
| 4-bit KV cache, `nested4` (25966669, `bench/out/kvquant_gpu/`) | 20.9 | 18.4 | 0.419 | 48.0% / 50.0% | 84.6% of drafts identical to fp |
| 4-bit KV cache, `nested4:w16:g16` | 11.7 | 18.4 | 0.416 | 48.0% / 50.0% | 85.1% identical |
| 2-bit KV cache, `nested2:w16:g16` | 10.1 | 18.4 | 0.381 | 48.0% / 50.0% | 52.8% identical |

- **KV-cache quantization does not pay off here.** It lets a larger batch fit under the cap (up to 128 vs 64),
  but every decode step dequantizes the whole cached prefix (no fused kernel), so throughput drops 2–4× and
  the best quantized run (16.1 drafts/s) stays below fp at batch 64 (32.4). Captions lose a little; the QA
  tasks do not change. It needs [hiq-serve](pipeline/kvquant.py) (`HIQ_SERVE`), which is not vendored here.
- **Encoder chunking and last-position logits** save memory at no cost in speed or quality and are the ones
  worth switching on for a smaller GPU. Neither was re-measured on the H100.
- The scan control holds with the quantized cache too: with another scan, CIDEr falls to 0.058 for fp and
  for `nested4:w16:g16` alike.

## 7. Human review (Shashwat Saket)

A draft goes to **NEEDS_REVIEW** instead of the lake when it is empty or repetitive, when its scan was
uploaded through the review app (no answer key), or when it falls in a random audit sample
(`NS_REVIEW_SAMPLE_PCT`, 0 by default). A reviewer approves, edits (the edited text is stored, the model's
draft is kept beside it), rejects (DEAD, stage "review"), or sends the study back to the GPU with a fresh
retry budget (also for a dead study; at most 3 times). Five new events (`ReviewRequested`, `ReviewApproved`,
`ReviewEdited`, `ReviewRejected`, `StudyRequeued`) go through the same state machine and accounting.
`events/review.py learn` turns reviewer decisions into a policy suggestion and the edits into a feedback set.

- **Real model, one L40S, 300 requests** (SLURM 26022192, `bench/out/review_l40s/`), 15% audit sampling,
  every 9th GPU pass failing, every 40th draft blanked, 17 bad uploads, decisions made by a **simulated
  reviewer** (`events/review.py`): PASS. 281 reports, 0 duplicate rows, 0 broken causation links; 56 reviews
  (29 approved, 22 edited, 2 rejected, 3 requeued and then completed), all 3 blanked drafts caught,
  0 flagged drafts stored without a decision.
- **Review app** (`events/review_app.py`, standard-library HTTP server; `events/serve.py` runs it with the whole
  stack): clinicians upload a scan (.npy or text), read the draft and decide. Token sign-in, same-origin header
  check; uploads with the wrong voxel count, NaN or constant values, an unknown subject, or a question missing
  are refused before Kafka. `serve.py --public` also opens a Cloudflare quick tunnel; it is off by default.
  End-to-end test (`events/tests/app_e2e.py`): 17 / 17 checks.
