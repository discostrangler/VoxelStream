"""Shared constants for the NeuroStream pipeline (no heavy imports here)."""
import os

ROOT = os.environ.get("NS_ROOT", os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
MINDLLM = f"{ROOT}/MindLLM"
STORE = f"{ROOT}/store"                       # shared scan storage (pilot: local disk)
SCANS = f"{STORE}/scans"                      # scans/subject_{s}/{split}.npy  (float32, one row per trial)
MANIFEST = f"{STORE}/manifest.parquet"        # one row per scan: subject, split, sample, row, n_voxels, sha256, ...
ITEMS = f"{STORE}/items.parquet"              # one row per servable request item: subject, split, sample, task, chat_idx
REFERENCES = f"{STORE}/references.parquet"
PROMPTS = f"{STORE}/prompts.pkl"                # (task, ikey, chat_idx) -> MindLLM chat record, built by bench/build_prompts.py    # answers, used only for grading, never given to the model
LAKE = f"{ROOT}/lake"                         # Delta tables + Spark checkpoints
BOOTSTRAP_FILE = f"{ROOT}/kafka/bootstrap.txt"

TASKS = ["coco-caption", "coco-caption-previous", "coco-qa", "a-okvqa"]
MODEL_VERSION = "mindllm-base"

TOPIC_REQUESTS = "requests"
TOPIC_VALIDATED = "validated"
TOPIC_RESULTS = "results"
TOPIC_DEAD = "dead-letter"

REQUIRED_FIELDS = ["request_id", "attempt", "subject", "split", "sample", "task",
                   "chat_idx", "model_version", "ts"]


# librdkafka's default partitioner (consistent_random, CRC32) puts a key on a different partition than
# Spark's Java producer (murmur2). Every Python producer must use the Java-compatible one, or one study's
# events split across partitions and the orchestrator sees them out of order (see FIXES.md, bug 1).
PRODUCER_CONF = {"partitioner": "murmur2_random"}


def bootstrap():
    return os.environ.get("KAFKA_BOOTSTRAP") or open(BOOTSTRAP_FILE).read().strip()
