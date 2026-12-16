"""MindLLM model loader and batched generation shared by the worker and the benchmarks.

  ScanStore verifies a packaged scan against the manifest before it reaches the model.
  Model loads MindLLM once and generates drafts in subject-grouped batches (the fMRI encoder takes one
  subject per pass); at batch size 1 the output is token-for-token MindLLM's own generate().
  DryRunModel and FailEvery stand in for CPU plumbing tests and fault injection.

    from model import Model, ScanStore, make_model
"""
import hashlib
import os
import sys
import time

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import uploads  # noqa: E402
from common import MANIFEST, PROMPTS, MINDLLM, TASKS  # noqa: E402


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
            print(f"[model] NS_KV_CACHE is CUDA-only; using transformers' own cache on {self.device}", flush=True)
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

