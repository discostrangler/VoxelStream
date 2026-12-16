# Shared pipeline utilities

Small modules used by the event-driven jobs, the benchmarks and the deployment scripts.

| Module | Env | What it does |
|---|---|---|
| `common.py` | any | Repository root, Kafka bootstrap lookup (`kafka/bootstrap.txt`), producer config with `murmur2_random` partitioning. |
| `spark_common.py` | neurostream-spark | `spark_session()` with the Delta and Kafka packages. |
| `uploads.py` | mindllm | NSD scan/item lookup and scan verification for replay and workers. |
| `model.py` | mindllm | MindLLM loader (`Model`, `ScanStore`, `make_model`) used by `events/worker.py` and the benchmarks, including the batched `generate` path. |
| `prepare_scans.py` | mindllm | One-off: packs the NSD test scans into `store/scans/` (read-only, sha256 per scan) and writes `store/items.parquet` and `store/references.parquet`. |
| `replay.py` | mindllm | Simulated uploads at a fixed rate (`--rate`) or as a burst, with optional bad-format, missing-scan and duplicate injection. |
| `kvquant.py` | mindllm | Nested-codebook KV-cache quantizer used by `bench/kvquant_*.py`. |

The event-driven pipeline itself lives in [`../events/`](../events/); the benchmark drivers in
[`../bench/`](../bench/).

## Environments

- `mindllm` (`envs/mindllm.yml`): torch 2.2.2, the MindLLM requirements, `confluent-kafka`.
- `neurostream-spark` (`envs/neurostream-spark.yml`): Spark 4.0.1, `delta-spark` 4.0.0, `deltalake`, `confluent-kafka`.
- Java: `module load openjdk/21.0.3` (Kafka 4.1 and Spark 4 both need it).
