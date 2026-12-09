# NeuroStream — homelab deployment (CPU control plane, Docker)

Runs the event-driven pipeline — Kafka (KRaft) + Spark Structured Streaming jobs + retry relay +
a **dry-run worker** (fake drafts, no GPU) — entirely in Docker. The real MindLLM GPU worker
needs ~13.5 GiB VRAM and is not part of this stack yet (see HOMELAB.md for the 4-bit plan).

## Services

| service | what | image |
|---|---|---|
| `kafka` | single-node KRaft broker; host access on `127.0.0.1:29092` | `apache/kafka:4.1.2` |
| `kafka-init` | one-shot topic creation (events + legacy phase-0 topics) | `apache/kafka:4.1.2` |
| `validator` | Spark job: `uploads` -> envelopes on `study.events` | `neurostream-spark:homelab` |
| `orchestrator` | Spark stateful job: study lifecycle, retries, DLQ | `neurostream-spark:homelab` |
| `lake-writer` | Spark job: Delta tables under `lake_events/` | `neurostream-spark:homelab` |
| `relay` | delayed retry relay (`draft.retry.*` -> `draft.jobs`) | `neurostream-spark:homelab` |
| `worker` | dry-run worker (`--dry-run 0.05`), consumes `draft.jobs` | `neurostream-spark:homelab` |
| `review` | human review app (upload / queue / studies) — https://neurostream-review.pxndey.com, token-gated | `neurostream-spark:homelab` |
| `site` | nginx: demo site at `/`, ops dashboard at `/dashboard/` — https://neurostream.pxndey.com | `nginx:alpine` |
| `replay` / `accounting` | on-demand tools (profile `tools`) | `neurostream-spark:homelab` |

State lives in the repo dir (git-ignored): `store/` (scans+manifest+items), `lake_events/`
(Delta + checkpoints), `runs/` (replay logs). Kafka data and the Maven/ivy jar cache are named
volumes. Memory limits are conservative (`SPARK_DRIVER_MEMORY=1g`, `local[2]`); the stack idles
around 4–5 GB RSS — `docker compose stop` it while training (dl-p2) is running.

## First start

```bash
cd /storage/pxndey/srv/neurostream
alias nsz='docker compose -f deploy/homelab/docker-compose.yml'   # zsh: no $VAR word-splitting

# 0) build (once) + seed a synthetic store (48 fake scans; for plumbing tests only)
nsz build
nsz run --rm --no-deps worker python deploy/homelab/seed_demo_store.py

# 1) up
nsz up -d
nsz ps
nsz logs --tail 20 validator orchestrator lake-writer relay worker review   # look for "running" / "ready"
```

Wait for the ready lines: `ev_validator running`, `orchestrator running`, `lake_writer running`,
`retry_relay running`, and the worker's `{"event": "ready", ...}` (first start downloads the
Kafka connector jars into the `ivy_cache` volume — can take a minute or two).

## Smoke test (green path, dry-run drafts)

```bash
# send 60 uploads at 6/s on subject 1 (writes runs/smoke.jsonl)
nsz run --rm replay python pipeline/replay.py --count 60 --rate 6 --subjects 1 \
    --topic uploads --log /app/runs/smoke.jsonl

# accounting gate: every request becomes exactly one report (or dead letter)
nsz run --rm accounting python events/accounting.py --log /app/runs/smoke.jsonl \
    --wait 120 --out /app/runs/accounting.json
```

Expect `"PASS": true` and 60 stored reports in `lake_events/reports` (can inspect with duckdb or
`deltalake` from the image). Fault injection flags (`--bad-format`, `--missing-scan`,
`--duplicate`) exercise the DLQ path.

## Host access to Kafka

Any host-side script (this repo) can talk to the broker with:

```bash
export KAFKA_BOOTSTRAP=localhost:29092          # on the homelab
export KAFKA_BOOTSTRAP=100.114.195.10:29092     # over the tailnet (the Mac worker — deploy/mac/)
```

The broker's EXTERNAL listener is bound to the tailscale IP, so tailnet machines (e.g. the Mac MPS
worker) join this same broker and the same topics — see `deploy/mac/README.md`.

## Notes

- `store/` seeded this way is synthetic. The real pilot (`prepare_scans.py`) needs the NSD data
  and the `mindllm` env — planned as a separate image/step.
- Kafka volumes: `neurostream_kafka_data`, jar cache: `neurostream_ivy_cache`.
- Logs: `docker compose -f deploy/homelab/docker-compose.yml logs -f <service>`.
