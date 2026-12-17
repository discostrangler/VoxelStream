# VoxelStream — homelab deployment (CPU control plane, Docker)

Runs the event-driven pipeline — Kafka (KRaft), the three Spark Structured Streaming jobs, the
retry relay, the review app and the static site — entirely in Docker. The real MindLLM GPU worker
needs ~13.5 GiB VRAM and runs on the Mac over the tailnet (`deploy/mac/`); it joins the same Kafka.

## Services

| service | what | image |
|---|---|---|
| `kafka` | single-node KRaft broker; tailnet access on `${KAFKA_EXTERNAL_IP}:29092` | `apache/kafka:4.1.2` |
| `kafka-init` | one-shot topic creation | `apache/kafka:4.1.2` |
| `validator` | Spark job: `uploads` -> envelopes on `study.events` | `neurostream-spark:homelab` |
| `orchestrator` | Spark stateful job: study lifecycle, retries, DLQ | `neurostream-spark:homelab` |
| `lake-writer` | Spark job: Delta tables under `lake_events/` | `neurostream-spark:homelab` |
| `relay` | delayed retry relay (`draft.retry.*` -> `draft.jobs`) | `neurostream-spark:homelab` |
| `review` | human review app (upload / queue / studies), token-gated — https://neurostream-review.pxndey.com | `neurostream-spark:homelab` |
| `site` | nginx: static site — https://neurostream.pxndey.com | `nginx:alpine` |
| `worker-dry-run` | fake drafts, no GPU; profile `demo` only — never in production | `neurostream-spark:homelab` |
| `tools` | one-off commands (replay, accounting, seed, shell); profile `tools` | `neurostream-spark:homelab` |

`worker-dry-run` is **not** part of the default stack: it exists for plumbing tests, and the Mac
worker is the real one. Enabling it while the Mac is running would race it for `draft.jobs`.
Upgrading from the old stack: run `nsz up -d --remove-orphans` once, so the previously always-on
`neurostream-worker-cpu0` container is removed.

State lives in the repo dir (git-ignored): `store/` (scans+manifest+items), `lake_events/`
(Delta + checkpoints), `runs/` (replay logs). Kafka data and the Maven/ivy jar cache are named
volumes. Memory limits are conservative (`SPARK_DRIVER_MEMORY=1g`, `local[2]`); the stack idles
around 4–5 GB RSS — `docker compose stop` it while training (dl-p2) is running.

## First start

```bash
cd /storage/pxndey/srv/neurostream
cp deploy/homelab/env.example deploy/homelab/.env   # tailnet IP + hostnames
alias nsz='docker compose -f deploy/homelab/docker-compose.yml'   # zsh: no $VAR word-splitting

# 0) build (once) + seed a synthetic store (48 fake scans; for plumbing tests only)
nsz build
nsz run --rm --no-deps tools python deploy/homelab/seed_demo_store.py

# 1) up (--remove-orphans clears the old always-on CPU worker after the rename)
nsz up -d --remove-orphans
nsz ps
nsz logs --tail 20 validator orchestrator lake-writer relay review   # look for "running" / "ready"
```

Wait for the ready lines: `ev_validator running`, `orchestrator running`, `lake_writer running`,
`retry_relay running`, and the review app's token. First start downloads the Kafka connector jars
into the `ivy_cache` volume — can take a minute or two.

## Smoke test (green path, dry-run drafts)

The smoke test needs a worker: either the Mac worker (`deploy/mac/`) or the demo dry-run worker.

```bash
# optional: fake drafts on CPU (stop it again when done)
nsz --profile demo up -d worker-dry-run

# send 60 uploads at 6/s on subject 1 (writes runs/smoke.jsonl)
nsz run --rm tools python pipeline/replay.py --count 60 --rate 6 --subjects 1 \
    --topic uploads --log /app/runs/smoke.jsonl

# accounting gate: every request becomes exactly one report (or dead letter)
nsz run --rm tools python events/accounting.py --log /app/runs/smoke.jsonl \
    --wait 120 --out /app/runs/accounting.json

nsz stop worker-dry-run
```

Expect `"PASS": true` and 60 stored reports in `lake_events/reports` (inspect with duckdb or
`deltalake` from the image). Fault injection flags (`--bad-format`, `--missing-scan`,
`--duplicate`) exercise the DLQ path.

## Host access to Kafka

Any host-side script (this repo) can talk to the broker with:

```bash
export KAFKA_BOOTSTRAP=localhost:29092          # on the homelab
export KAFKA_BOOTSTRAP=100.114.195.10:29092     # over the tailnet (the Mac worker — deploy/mac/)
```

The broker's EXTERNAL listener is bound to the tailscale IP (`KAFKA_EXTERNAL_IP` in `.env`), so
tailnet machines join this same broker and the same topics — see `deploy/mac/README.md`.

## Notes

- `store/` seeded this way is synthetic. The real pilot (`prepare_scans.py`) needs the NSD data
  and the `mindllm` env — planned as a separate image/step.
- Kafka volumes: `neurostream_kafka_data`, jar cache: `neurostream_ivy_cache`.
- Logs: `docker compose -f deploy/homelab/docker-compose.yml logs -f <service>`.
