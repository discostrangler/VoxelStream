"""GPU report generator: keep MindLLM loaded, consume `validated`, write drafts to `results`.

Per request:
  1. fetch the scan from shared storage and verify its sha256 against the manifest
  2. build the prompt with MindLLM's own dataset code (identical to the standalone model)
  3. generate the draft (greedy, so the pipeline and a standalone run give the same text)
  4. publish the result, wait for Kafka to acknowledge it, and only then commit the offset
A worker killed between 3 and 4 leaves the offset uncommitted, so the request is served again by
another worker (at-least-once); the results table collapses the duplicate by request_id.
Failures: a missing/corrupt scan goes straight to dead-letter; a generation error is retried
(re-queued with attempt+1) up to --max-attempts, then dead-lettered.

    python pipeline/generator.py --worker-id gpu0                 # real model, needs a GPU
    python pipeline/generator.py --worker-id cpu0 --dry-run 0.5   # fake 0.5 s drafts, for plumbing tests
"""
import argparse
import hashlib
import json
import os
import signal
import socket
import sys
import time

import numpy as np
import pandas as pd
from confluent_kafka import Consumer, KafkaError, Producer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import uploads  # noqa: E402
from common import (MANIFEST, PRODUCER_CONF, PROMPTS, MINDLLM, MODEL_VERSION, TOPIC_DEAD, TOPIC_RESULTS,  # noqa: E402
                    TOPIC_VALIDATED, TASKS, bootstrap)

STOP = False


def _stop(*_):
    global STOP
    STOP = True


def subject_batches(reqs_and_voxels, max_batch=None):
    """Indices grouped by subject (MindLLM's encoder takes one subject per pass), each group cut into GPU
    batches of at most max_batch, groups in order of first appearance. A worker that pulls 8x its batch size
    from Kafka gets full batches even when traffic mixes all 8 subjects (16 mixed requests = ~8 passes of 2)."""
    groups = {}
    for i, (req, _) in enumerate(reqs_and_voxels):
        groups.setdefault(int(req["subject"]), []).append(i)
    step = max_batch or len(reqs_and_voxels) or 1
    return [idx[j:j + step] for idx in groups.values() for j in range(0, len(idx), step)]


class ScanStore:
    """Read-only access to the packaged scans, with checksum verification."""

    def __init__(self):
        m = pd.read_parquet(MANIFEST)
        self.index = {(int(r.subject), r.split, r.sample): (r.path, int(r.row), r.sha256)
                      for r in m.itertuples()}
        self.arrays = {}

    def get(self, subject, split, sample):
        key = (int(subject), split, sample)
        if split == uploads.SPLIT:  # uploaded through the review app: one file + sidecar per scan
            m = uploads.meta(subject, sample)
            if m is None:
                raise LookupError("scan_not_in_manifest")
            self.index[key] = (uploads.path(subject, sample), 0, m["sha256"])
        if key not in self.index:
            raise LookupError("scan_not_in_manifest")
        path, row, sha = self.index[key]
        if not os.path.exists(path):
            self.arrays.pop(path, None)
            raise LookupError("scan_file_missing")
        if path not in self.arrays:
            self.arrays[path] = np.load(path, mmap_mode="r")
        v = np.array(self.arrays[path][row], dtype=np.float32)
        if hashlib.sha256(v.tobytes()).hexdigest() != sha:
            raise LookupError("scan_checksum_mismatch")
        return v


class DatasetPrompter:
    """Builds model inputs exactly as MindLLM's test dataloader does, from a scan we supply.
    Slow to start (~12 min: MindLLM builds 1.7M instruction records to look up 64k), so workers use
    Prompter below; this one builds and checks store/prompts.pkl (bench/build_prompts.py)."""

    def __init__(self, tokenizer, subjects, tasks=TASKS):
        from src.dataset import fMRIInstructionDataModule
        self.ds, self.collate = {}, None
        for task in tasks:
            dm = fMRIInstructionDataModule(tokenizer=tokenizer, task=task, subjects=subjects,
                                           group_by_coco=False, num_workers=0, batch_size=1)
            dm.setup("test")
            assert len(dm.test_data) == 1, f"{task}: expected one source"
            self.ds[task] = dm.test_data[0]
            self.collate = dm.collate_fn

    def batch(self, reqs_and_voxels):
        import torch
        items = []
        for req, voxels in reqs_and_voxels:
            ds = self.ds[req["task"]]
            subj = f"subject_{req['subject']}"
            ikey = f"{subj}-{req['split']}-{req['sample']}"
            if req["split"] == uploads.SPLIT:   # no instruction record: built from MindLLM's templates
                chat = uploads.chat(req["subject"], req["sample"])
            else:
                chat = ds.instruction_dataset[ikey][req["chat_idx"]]
            item = ds.process_sample(voxels, ikey, chat)
            item["subject"] = subj
            items.append(item)
        b = self.collate(items)
        assert isinstance(b["voxels"], torch.Tensor)
        return b


class Prompter(DatasetPrompter):
    """Same inputs as DatasetPrompter (checked item for item by bench/build_prompts.py), from the saved
    chat records: MindLLM's own process_sample and collator, without building the instruction datasets."""

    def __init__(self, tokenizer, subjects=None):
        import pickle
        from src.dataset import DataCollator, fMRIInstructionDataset
        with open(PROMPTS, "rb") as f:
            chats = pickle.load(f)
        self.collate = DataCollator(tokenizer)       # what fMRIInstructionDataModule.collate_fn is
        self.ds = {}
        for task in TASKS:
            ds = fMRIInstructionDataset.__new__(fMRIInstructionDataset)  # only what process_sample reads
            ds.tokenizer, ds.image_processor, ds.generate_prompt = tokenizer, None, True
            ds.instruction_dataset = chats[task]     # ikey -> {chat_idx: chat}
            self.ds[task] = ds


class Model:
    def __init__(self, subjects, kv=None, device=None, encoder_chunk=None, last_logits=None):
        """kv: KV-cache spec for pipeline/kvquant.make_cache ('nested4', ...); default $NS_KV_CACHE, else HF's own.
        encoder_chunk: fMRI encoder micro-batch ($NS_ENCODER_CHUNK, e.g. 8; default 0 = whole batch at once).
        last_logits: prefill logits for the last position only ($NS_LAST_LOGITS=1; default 0 = all positions).
        Both are off by default so the published H100 runs (docs/RESULTS.md) reproduce exactly; on an L40S
        they gave the same quality with less memory (bench/out/encoder_chunk_gpu, bench/out/last_logits_gpu)."""
        os.chdir(MINDLLM)
        sys.path.insert(0, MINDLLM)
        os.environ.setdefault("WANDB_MODE", "disabled")  # -> sdpa attention, no wandb
        import torch
        from src.dataset import create_tokenizer
        from src.models.mindllm import MindLLM
        self.torch = torch
        from omegaconf import OmegaConf
        tok = create_tokenizer("data/models/vicuna-7b-v1.5")
        # the checkpoint's hparams do not carry the encoder config (smoke test 25692130 failed on this);
        # this config matches every fmri_encoder weight in the checkpoint (checked strictly on CPU)
        self.model = MindLLM.load_from_checkpoint("data/models/MindLLM/mindllm-base.ckpt", strict=False,
                                                  encoder=OmegaConf.load("config/encoder/neuro_informed_attn.yaml"),
                                                  model_id="data/models/vicuna-7b-v1.5", tokenizer=tok,
                                                  peft_config=None)
        self.device = torch.device(device or os.environ.get("NS_DEVICE", "cuda"))
        self.kv = kv if kv is not None else os.environ.get("NS_KV_CACHE") or None
        self.encoder_chunk = encoder_chunk if encoder_chunk is not None else int(os.environ.get("NS_ENCODER_CHUNK", 0)) or None
        self.last_logits = last_logits if last_logits is not None else os.environ.get("NS_LAST_LOGITS", "0") == "1"
        self.model.to(self.device).eval()
        self.prompter = Prompter(tok) if os.path.exists(PROMPTS) else DatasetPrompter(tok, subjects)
        self.gpu = torch.cuda.get_device_name(0) if self.device.type == "cuda" else str(self.device)

    def _cache(self):
        if not self.kv:
            return None
        if self.device.type != "cuda":
            print(f"[generator] NS_KV_CACHE is CUDA-only; using transformers' own cache on {self.device}", flush=True)
            return None
        sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
        from kvquant import make_cache
        cfg = self.model.lm.config
        return make_cache(self.kv, cfg.hidden_size // cfg.num_attention_heads)

    def generate(self, reqs_and_voxels, max_batch=None):
        """Batched GPU passes per subject (subject_batches); drafts come back in request order.
        At batch size 1 this is token-for-token MindLLM's own generate()."""
        from lightning.pytorch.utilities import move_data_to_device
        out = [None] * len(reqs_and_voxels)
        for idx in subject_batches(reqs_and_voxels, max_batch):
            b = move_data_to_device(self.prompter.batch([reqs_and_voxels[i] for i in idx]), self.device)
            with self.torch.no_grad():
                toks = self.model.generate_batched(kv_cache=self._cache(), encoder_chunk=self.encoder_chunk,
                                                   last_logits=self.last_logits, **b)
            for i, t in zip(idx, self.model.tokenizer.batch_decode(toks, skip_special_tokens=True)):
                out[i] = t.strip()
        if self.device.type == "cuda":
            self.torch.cuda.synchronize()
        elif self.device.type == "mps":
            self.torch.mps.synchronize()
        return out


class DryRunModel:
    """No GPU: returns a placeholder draft after a fixed delay. For pipeline plumbing tests."""

    def __init__(self, seconds):
        self.seconds = seconds
        self.gpu = "dry-run"

    def generate(self, reqs_and_voxels, max_batch=None):
        time.sleep(self.seconds * len(reqs_and_voxels))
        return [f"[dry-run draft] {r['task']} subject {r['subject']} {r['sample']} "
                f"(voxel mean {v.mean():.4f})" for r, v in reqs_and_voxels]



class FailEvery:
    """Failure injection (tests, demo): every Nth generate() call does the work, then raises.
    Wraps the real model as well as the dry-run one."""

    def __init__(self, model, n):
        self.model, self.n, self.calls = model, n, 0

    def __getattr__(self, name):
        return getattr(self.model, name)

    def generate(self, *a, **k):
        out = self.model.generate(*a, **k)
        self.calls += 1
        if self.calls % self.n == 0:
            raise RuntimeError("injected generation failure")
        return out


def make_model(dry_run, fail_every, subjects):
    model = DryRunModel(dry_run) if dry_run is not None else Model(subjects)
    return FailEvery(model, fail_every) if fail_every else model

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--worker-id", default=f"{socket.gethostname()}-{os.getpid()}")
    ap.add_argument("--group", default="generators")
    ap.add_argument("--batch-size", type=int, default=1, help="requests pulled per poll / GPU pass")
    ap.add_argument("--max-attempts", type=int, default=3)
    ap.add_argument("--subjects", type=int, nargs="+", default=list(range(1, 9)))
    ap.add_argument("--dry-run", type=float, default=None, metavar="SECONDS")
    ap.add_argument("--fail-every", type=int, default=0, help="failure injection: every Nth batch fails after generating")
    ap.add_argument("--max-requests", type=int, default=0, help="exit after this many (0 = run forever)")
    ap.add_argument("--session-timeout-ms", type=int, default=10000,
                    help="how fast the group notices a dead worker (heartbeats run on a background thread)")
    ap.add_argument("--crash-after-publish", type=int, default=0, metavar="N",
                    help="failure test: hard-exit after publishing batch N but before committing it")
    args = ap.parse_args()
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    bs = bootstrap()
    store = ScanStore()
    t = time.time()
    model = make_model(args.dry_run, args.fail_every, args.subjects)
    load_s = time.time() - t
    print(json.dumps({"event": "ready", "worker": args.worker_id, "gpu": model.gpu,
                      "load_seconds": round(load_s, 1)}), flush=True)

    producer = Producer({**PRODUCER_CONF, "bootstrap.servers": bs, "enable.idempotence": True, "acks": "all"})
    consumer = Consumer({"bootstrap.servers": bs, "group.id": args.group,
                         "enable.auto.commit": False, "auto.offset.reset": "earliest",
                         # a 7B generation can take a while; don't get kicked out of the group mid-batch
                         "max.poll.interval.ms": 900000, "session.timeout.ms": args.session_timeout_ms,
                         "heartbeat.interval.ms": max(1000, args.session_timeout_ms // 3)})
    consumer.subscribe([TOPIC_VALIDATED])

    def dead(req, reason, detail=""):
        msg = {"request_id": req.get("request_id"), "attempt": req.get("attempt"),
               "subject": req.get("subject"), "sample": req.get("sample"), "task": req.get("task"),
               "run_id": req.get("run_id"), "ts": req.get("ts"), "stage": "generate",
               "reason": reason, "detail": detail[:500], "failed_ts": time.time(),
               "worker": args.worker_id}
        producer.produce(TOPIC_DEAD, key=str(req.get("request_id")), value=json.dumps(msg))

    served, batches = 0, 0
    while not STOP:
        msgs = consumer.consume(num_messages=args.batch_size, timeout=1.0)
        msgs = [m for m in msgs if m.error() is None or m.error().code() != KafkaError._PARTITION_EOF]
        if not msgs:
            continue
        work = []
        for m in msgs:
            if m.error():
                print(json.dumps({"event": "kafka_error", "error": str(m.error())}), flush=True)
                continue
            req = json.loads(m.value())
            req["kafka_partition"], req["kafka_offset"] = m.partition(), m.offset()
            try:
                work.append((req, store.get(req["subject"], req["split"], req["sample"])))
            except LookupError as e:
                dead(req, str(e))
        fetched_ts = time.time()

        if work:
            start = time.time()
            try:
                drafts = model.generate(work)
                err = None
            except Exception as e:  # noqa: BLE001 - any model failure is retried, then dead-lettered
                drafts, err = None, f"{type(e).__name__}: {e}"
                if "out of memory" in str(e).lower() and hasattr(model, "torch"):
                    t = model.torch
                    if t.cuda.is_available():
                        t.cuda.empty_cache()
                    elif hasattr(t, "mps") and t.mps.is_available():
                        t.mps.empty_cache()
            end = time.time()
            for i, (req, _) in enumerate(work):
                if err is None:
                    res = dict(req, status="ok", draft=drafts[i], worker=args.worker_id, gpu=model.gpu,
                               batch_size=len(work), fetched_ts=fetched_ts, gen_start_ts=start,
                               gen_end_ts=end, gpu_seconds=(end - start) / len(work),
                               model_version=MODEL_VERSION)
                    producer.produce(TOPIC_RESULTS, key=req["request_id"], value=json.dumps(res))
                elif req.get("attempt", 0) + 1 < args.max_attempts:
                    producer.produce(TOPIC_VALIDATED, key=req["request_id"],
                                     value=json.dumps(dict(req, attempt=req.get("attempt", 0) + 1,
                                                           last_error=err)))
                else:
                    dead(req, "too_many_retries", err)
        # results must be durable before we tell Kafka we are done with these requests
        if producer.flush(60) != 0:
            # Exit without committing: the consumer position has already moved past these requests,
            # so carrying on would let a later commit skip them. On restart they are served again.
            print(json.dumps({"event": "flush_timeout_exit", "worker": args.worker_id}), flush=True)
            consumer.close()
            sys.exit(2)
        batches += 1
        if args.crash_after_publish and batches == args.crash_after_publish:
            print(json.dumps({"event": "injected_crash_after_publish", "worker": args.worker_id,
                              "uncommitted": len(msgs), "ts": time.time()}), flush=True)
            os._exit(9)  # results are in Kafka, offsets are not committed -> these get served twice
        consumer.commit(asynchronous=False)
        served += len(msgs)
        if args.max_requests and served >= args.max_requests:
            break

    consumer.close()
    print(json.dumps({"event": "stopped", "worker": args.worker_id, "served": served}), flush=True)


if __name__ == "__main__":
    main()
