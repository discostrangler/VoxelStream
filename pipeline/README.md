# NeuroStream pipeline (pilot scale)

```
replay.py ──> Kafka `requests` ──> validate_stream.py (Spark) ──> `validated` ──> generator.py (GPU) ──> `results`
                                          │                                            │                  │
                                          └──────────────> `dead-letter` <─────────────┘                  │
                                                                 │                                        │
                                                                 └──────> results_sink.py (Spark) <───────┘
                                                                              │
                                                       lake/reports, results_history, dead_letters (Delta)
                                                                              │
                                                                        dashboard.py
```

| Piece | Env | What it does |
|---|---|---|
| `prepare_scans.py` | mindllm | One-off. Packs NSD test scans as float32 into `store/scans/` (read-only, sha256 per scan) and writes `store/items.parquet` (64,351 servable items) and `store/references.parquet` (answers, grading only). |
| `replay.py` | mindllm | Simulated hospital uploads at a fixed rate (`--rate`) or as a burst (`--burst`), with optional bad-format / missing-scan / duplicate injection. |
| `validate_stream.py` | neurostream-spark | Spark Structured Streaming. Drops re-sent requests, checks format, task, model version, scan and item, then routes each request to `validated` or `dead-letter`. Logs every request to `lake/requests`. |
| `generator.py` | mindllm | Loads MindLLM once and serves `validated`. Verifies the scan checksum, builds the prompt with MindLLM's own dataset code, publishes the draft, and only then commits the offset. Retries up to 3 times, then dead-letters. `--dry-run S` swaps the model for an S-second placeholder (CPU tests). |
| `results_sink.py` | neurostream-spark | `results` + `dead-letter` to Delta. MERGE keeps one row per request in `lake/reports`. |
| `accounting.py` | neurostream-spark | Checks that every sent request ended as a report or a dead-letter, that no report is duplicated, and computes latency. |
| `dashboard.py` | neurostream-spark | Writes `dashboard/index.html` with volume, wait times, failures, GPU time and queue depth. `--watch 10` keeps it live. |
| `e2e_dryrun.sh`, `failure_tests.py` | – | CPU end-to-end test and the four failure experiments. |

## Environments

- `mindllm` (`envs/mindllm.yml`: torch 2.2.2, MindLLM requirements, confluent-kafka).
- `neurostream-spark` (`envs/neurostream-spark.yml`: Spark 4.0.1, delta-spark 4.0.0, deltalake).
- Java: `module load openjdk/21.0.3` (Kafka 4.1 and Spark 4 both need it).

## Running it by hand (one compute node)

```bash
cd <repository root>
module load openjdk/21.0.3
kafka/start_kafka.sh && kafka/create_topics.sh
SP=<neurostream-spark env>/bin/python
GP=<mindllm env>/bin/python
$SP pipeline/validate_stream.py &
$SP pipeline/results_sink.py &
$GP pipeline/generator.py --worker-id gpu0 &          # on a GPU node; add --dry-run 0.2 on CPU
$GP pipeline/replay.py --count 200 --rate 2 --log runs/my_run.jsonl
$SP pipeline/accounting.py --log runs/my_run.jsonl --wait 300
$SP pipeline/dashboard.py --watch 10                  # open dashboard/index.html
```

A generator on another node reads the broker address from `kafka/bootstrap.txt`. The broker
binds to the node's IPv4 address because `hostname -f` resolves to an IPv6 link-local address
on these nodes, which breaks Kafka.

## Known limits

- Only the NSD **test** split is replayed (21,118 scans, 64,351 requests), because only it has
  references for grading.
- MindLLM's `generate()` loops over the batch one item at a time. `--batch-size` groups
  requests per poll, but a real batched GPU pass still has to be written.
- The validation stage adds about 2 s of latency (1 s micro-batch trigger plus Spark overhead).
