# NeuroStream — TODO and HPC Runbook

Project: fMRI-to-text decoding with MindLLM on a Kafka + Spark + object-store pipeline.
See `BIGDATA_PLAN.md` for the full plan. This file records what we learned about the
NYU Torch cluster (checked 2026-11-19 from login node `cs616`) and turns it into the
working task list. Dataset sizes were measured against the Hugging Face repo API on
the same day.

---

## 1. Immediate TODOs (Phase 0)

- [ ] Clone the official MindLLM repo (https://github.com/Graph-and-Geometric-Learning/MindLLM) and read its pinned requirements. Our overlay has transformers 5.17.0; the MindLLM code is from early 2025 and most likely wants transformers 4.x around Vicuna-7B. Decide early whether to pin down inside the project env.
- [ ] Create a second overlay for this project (for example `environment-bigdata.ext3`, cloned from the existing `environment-pypdf.ext3` base). Do not mutate `environment.ext3` with `:rw` — it is the shared SLN env and is in active use.
- [ ] Install into the project overlay: the official MindLLM requirements, `pyspark`, a Kafka python client (`kafka-python-ng` or `confluent-kafka`), `delta-spark`, `minio` client, `streamlit`.
- [ ] Download on the **login node** (compute nodes have no internet) into `$SCRATCH`, with `HF_HOME=/scratch/$USER/hf_cache`:
  - `mindllm-base.ckpt` (1.94 GB) from `BoltzmachineQ/MindLLM`
  - Vicuna-7B base (~13.5 GB BF16, `lmsys/vicuna-7b-v1.5`)
  - `nsd0/subject_1.h5` (3.93 GB) + `roi/subj01/` for the pilot subject
  - the caption/QA cache JSONs from `cache/` (`coco-caption.json` 351 MB, `coco-qa.json` 33 MB, others as needed)
  - `COCO_73k_subj_indices.hdf5` + `nsd_stim_info_merged.csv` (the trial↔stimulus mapping)
  - Pilot total ≈ 20 GB; full repo excluding `whole_brain/` ≈ 63 GB; scratch has 2.1 TB free.
- [ ] Audit `subject_1.h5` per plan §3: shapes, dtypes, voxel selection, normalization, region inputs, trial/stimulus indexing. Trace several examples end to end against the mapping files.
- [ ] Review NSD terms, Vicuna license, and checkpoint licensing before distributing anything (plan §3 audit item 1).
- [ ] Go/no-go: run the official inference path on real data on one GPU before building any streaming.
- [ ] Shakedown: confirm an apptainer Kafka broker and MinIO bind ports cleanly inside a job on Torch.

## 2. How to run on Torch

### Accounts and submission

Accounts: `torch_pr_60_{general,tandon_priority,tandon_advanced}`, `torch_pr_62_{general,tandon_priority}`.
Every submission needs `--account=`. Do not name partitions — the scheduler routes across
all partitions the account can reach (group jobs land on `a100_tandon`, `h200_tandon`,
`l40s_public`, `h200_public`, `cs`, `cl`, `cpu_short`). Pin a GPU family with
`--constraint='h100|h200'` when it matters. GPUs via `--gres=gpu:N`.

Documented quota: 24 GPUs per user for jobs with wall time < 48 h. GPU partitions have no
MaxTime cap and our QOS is plain `normal`; long jobs are fine in practice (our opencode
session has sat on a `cs` node for 3.5 days).

Preemption (bursting onto stakeholder nodes we do not own, with automatic requeue):

```
#SBATCH --comment="preemption=yes;requeue=true"
```

### GPU utilization kill policy — design constraint

Jobs sustaining GPU utilization below threshold get canceled aggressively
(warning threshold in parentheses): `gh*` 60 % (75 %), `gl*`/`ga*`/`gr*` 50 % (70 %),
everything else 10 % (50 %). A persistent GPU worker idling between Kafka messages is
exactly the profile that gets culled on the H-family nodes. Consequences for the design:

- Run load tests as bounded sbatch jobs in which the producer actually saturates the worker.
- Do not hold an idle GPU allocation between experiments; the control plane (Kafka, Spark,
  MinIO, Streamlit) runs without GPU time.
- The GPU-utilization axis of the experiments is measured within runs, not by parking workers.

### No internet on compute nodes

All downloads (models, datasets, pip/conda packages, Kafka/MinIO/Spark images and jars)
happen on the login node or the data transfer node, into `$SCRATCH` or the overlay.
The pipeline itself is intra-cluster and needs no internet at runtime.

### Storage

| Space | Quota | Current use | Notes |
|---|---|---|---|
| `$HOME` | 50 GB / 30k files | 2 GB | keep code and slurm scripts here |
| `$SCRATCH` | 5 TB / 5M files | 2.89 TB (2.1 TB free) | no backup; files untouched for 60 days are purged |
| `$ARCHIVE` | 2 TB / 20k files | 1.77 TB (88.7 % full) | backed up; login nodes only; nearly full |

The 60-day scratch purge means pinned datasets and model caches need either regular access
or a copy in the archive — and the archive has little headroom, so plan what actually goes
there.

### MVP job shape (one node, one GPU)

```bash
#!/bin/bash
#SBATCH --account=torch_pr_60_general
#SBATCH --gres=gpu:1
#SBATCH --constraint=l40s          # 48 GB fits the 7B model; use h100 for headroom
#SBATCH --cpus-per-task=16
#SBATCH --mem=100G
#SBATCH --time=06:00:00
#SBATCH --output=/scratch/%u/BIGDATA/bigdata-final-project/slurm_logs/%x_%j.out
#SBATCH --error=/scratch/%u/BIGDATA/bigdata-final-project/slurm_logs/%x_%j.err

# GPU worker: MindLLM loaded once, consumes from Kafka
apptainer exec --nv --overlay /scratch/$USER/_ENVS/environment-bigdata.ext3:ro \
    /share/apps/images/cuda12.8.1-cudnn9.8.0-ubuntu24.04.2.sif \
    /bin/bash -c "source /ext3/env.sh && python src/inference/worker.py" &

# Kafka (KRaft, no zookeeper), MinIO, and Spark run alongside in the same job,
# from images pulled once on the login node, or from pip packages in the overlay
# (openjdk 21.0.7 is already present inside the container image).
wait
```

### Spark

The OOD "Spark Standalone Cluster" interactive app launches a Spark standalone cluster
through SLURM (choose cores, memory, GPU type, account, hours, working directory) and
gives the master URL for a paired Jupyter session. The app description still says
"Greene" — stale copy, but it is the Torch app catalog. This removes the need to
containerize Spark ourselves.

Two things the app does not provide, both fetched on the login node and cached in scratch:
the Kafka connector jars (`spark-sql-kafka-0-10` + `kafka-clients`) and the Delta Lake jars.

### Kafka and MinIO

No Kafka or MinIO modules exist on Torch and there is no Java module outside the container
(`module spider` finds neither). Options, in preferred order:

1. `apache/kafka` or `bitnami/kafka` apptainer image, pulled on the login node, run with
   KRaft inside a job; MinIO as an image or its single static binary.
2. pip/conda route inside the project overlay, using the Java 21 already in the image.

Dashboard access from a laptop: SSH tunnel through the login proxy
(`Host cs* ... ProxyCommand ssh -W %h:%p torch` per the docs config), NYU VPN required
off campus.

## 3. Hardware on Torch (measured via sinfo/scontrol, 2026-11-19)

| Family | Partitions | Nodes × GPUs | VRAM each | RAM/node | MindLLM fit |
|---|---|---|---|---|---|
| L40S | `l40s`, `l40s_public` | 68 × 4 | 48 GB | 512 GB | fits, tightest, most abundant |
| H100 | `h100`, `h100_tandon` | 15 × 4 | 80 GB | 1.5 TB | comfortable |
| H200 | `h200`, `h200_tandon` | 34 × 8 | 141 GB | 2 TB | comfortable |
| B200 | `b200` | 15 × 8 | 192 GB | 3 TB | comfortable |
| A100 | `a100`, `a100_tandon` | 43 × 4 | 40/80 GB | 512 GB–1 TB | fits |
| RTX Pro 6000 | `rtx6000` | 6 × 8 | 48 GB | 1.5 TB | fits |
| CPU | `cs`, `cl` | 184 + 7 | — | 512 GB / 3 TB | Kafka, Spark, MinIO, analytics |

Phase-0 VRAM question answered: any single modern GPU on this cluster runs the model.
L40S is the workhorse tier.

## 4. Dataset inventory (HF repo API, 2026-11-19)

`BoltzmachineQ/brain-instruction-tuning` — fMRI responses:

| File | Size |
|---|---|
| `nsd0/subject_1.h5` | 3.93 GB |
| `nsd0/subject_2.h5` | 3.58 GB |
| `nsd0/subject_3.h5` | 3.05 GB |
| `nsd0/subject_4.h5` | 2.48 GB |
| `nsd0/subject_5.h5` | 3.28 GB |
| `nsd0/subject_6.h5` | 3.56 GB |
| `nsd0/subject_7.h5` | 3.20 GB |
| `nsd0/subject_8.h5` | 2.70 GB |
| **total** | **25.8 GB** |

Everything else in the repo:

| Item | Size | Note |
|---|---|---|
| `coco.tar` (stimulus images) | 27.7 GB | evaluation-side asset |
| `whole_brain/` | 71 GB | two tars only (subject 1: 42 GB, subject 8: 29 GB); skip for the pilot |
| `cache/` prebuilt task JSONs | 6.35 GB | `coco-caption.json` 351 MB, `coco-caption-previous.json` 581 MB, `coco-qa.json` 33 MB, +15 more |
| task annotation JSONs (VQA, VQAv2, aokvqa, okvqa, st-vqa, tallyqa, visdial, fsvqa, lamm, visual-genome, paragraph-captioning) | ~2.9 GB combined | largest: `visdial_1.0_train.json` 1.07 GB |
| `roi/` | 8 per-subject dirs | sizes not yet measured |
| `COCO_73k_subj_indices.hdf5`, `nsd_stim_info_merged.csv` | < 12 MB | trial↔stimulus mapping for the audit |
| `mindllm-base.ckpt` (model repo) | 1.94 GB | encoder + projection only; Vicuna-7B comes separately |

## 5. Environment inventory (`_ENVS/environment.ext3`, 11 GB overlay)

Present and working (miniforge base, Python 3.11.16):

| Package | Version |
|---|---|
| torch / torchvision / torchaudio | 2.14.0+cu130 / 0.29.0 / 2.11.0 |
| transformers | 5.17.0 |
| datasets / huggingface_hub / accelerate / safetensors | 5.0.1 / 1.33.0 / 1.15.0 / 0.8.0 |
| h5py / pandas / numpy / boto3 | current |
| `hf` CLI | present |
| Java | openjdk 21.0.7 inside the container |

Missing (to install in the project overlay): `pyspark`, Kafka python client, `delta-spark`,
MinIO tooling, `streamlit`, and the official MindLLM pinned requirements.

There are two overlays today: `environment.ext3` (active, shared SLN env) and
`environment-pypdf.ext3` (older copy — use as the clone base for the new project env).

## 6. Open questions to resolve during Phase 0

- Exact transformers (and tokenizers) version MindLLM needs; whether it runs against 5.x at all.
- Whether cross-node Kafka/Spark networking behaves on Torch (fine for single-node MVP; test before multi-node worker scaling).
- Sizes of `roi/subj0X/` and `nsddata_stimuli/` (unmeasured; check before downloading).
- Where Spark Structured Streaming checkpoints and Delta tables live when Spark runs via the OOD app (the OOD session is ephemeral — checkpoints must be on scratch, never in the session dir).
- NSD data-use terms and how much of `cache/` we may redistribute (plan §3 audit).
