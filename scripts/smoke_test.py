"""GPU smoke test for NeuroStream: run MindLLM on N real NSD test trials per task.

Checks that the full model (fMRI encoder checkpoint + Vicuna-7B) assembles, measures
seconds per draft, scores drafts against references, and runs the wrong-study control
(voxels shuffled across trials; quality should drop).

Run from the MindLLM repo root (it reads data/ relative to cwd):
    WANDB_MODE=disabled python ../scripts/smoke_test.py --n 20 --out ../outputs/smoke
"""
import argparse
import json
import os
import random
import sys
import time

import torch
from omegaconf import OmegaConf
from lightning.pytorch.utilities import move_data_to_device

sys.path.insert(0, os.getcwd())  # run from the MindLLM repo root so `import src` resolves

from src.dataset import create_tokenizer, fMRIInstructionDataModule
from src.models.mindllm import MindLLM

TASKS = ["coco-caption", "coco-caption-previous", "coco-qa", "a-okvqa"]
VICUNA = "data/models/vicuna-7b-v1.5"
CKPT = "data/models/MindLLM/mindllm-base.ckpt"
# The checkpoint's saved hparams do not carry the encoder, so pass it as main.py does.
# Verified on CPU: this config matches every fmri_encoder weight in the checkpoint (strict).
ENCODER = OmegaConf.load("config/encoder/neuro_informed_attn.yaml")


def sync(device):
    if device.type == "cuda":
        torch.cuda.synchronize()
    elif device.type == "mps":
        torch.mps.synchronize()


def device_name(device):
    if device.type == "cuda":
        return torch.cuda.get_device_name(0)
    if device.type == "mps":
        return "mps (Apple GPU)"
    return str(device)


def first_n_batches(dl, n):
    out = []
    for b in dl:
        if isinstance(b, (list, tuple)):
            b = b[0]
        out.append(b)
        if len(out) >= n:
            break
    return out


def norm(s):
    return " ".join(str(s).lower().strip().rstrip(".").split())


def flat_refs(answers):
    # answers arrive collated for batch size 1: list of str, or list of list/tuple of str
    refs = []
    for a in answers:
        refs.extend(a if isinstance(a, (list, tuple)) else [a])
    return [str(r) for r in refs]


def caption_scores(preds, refs):
    from pycocoevalcap.bleu.bleu import Bleu
    from pycocoevalcap.cider.cider import Cider
    from pycocoevalcap.rouge.rouge import Rouge
    from pycocoevalcap.tokenizer.ptbtokenizer import PTBTokenizer

    tok = PTBTokenizer()
    gts = tok.tokenize({i: [{"caption": r} for r in rs] for i, rs in enumerate(refs)})
    res = tok.tokenize({i: [{"caption": p}] for i, p in enumerate(preds)})
    bleu, _ = Bleu(4).compute_score(gts, res)
    rouge, _ = Rouge().compute_score(gts, res)
    cider, _ = Cider().compute_score(gts, res)
    return {"BLEU-4": bleu[3], "ROUGE-L": rouge, "CIDEr": cider}


def qa_scores(task, preds, refs):
    if task == "a-okvqa":  # multiple choice: compare the chosen letter
        hit = [norm(p)[:1] == norm(r[0])[:1] for p, r in zip(preds, refs)]
    else:
        hit = [norm(p) in {norm(x) for x in r} for p, r in zip(preds, refs)]
    return {"accuracy": sum(hit) / max(len(hit), 1)}


def score(task, preds, refs):
    if task.startswith("coco-caption"):
        return caption_scores(preds, refs)
    return qa_scores(task, preds, refs)


@torch.no_grad()
def run(model, batches, device):
    preds, secs = [], []
    for b in batches:
        b = move_data_to_device(b, device)
        sync(device)
        t = time.time()
        toks = model.generate(**b)
        sync(device)
        secs.append(time.time() - t)
        preds.append(model.tokenizer.batch_decode(toks, skip_special_tokens=True)[0].strip())
    return preds, secs


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=20)
    ap.add_argument("--subject", type=int, default=1)
    ap.add_argument("--out", default="../outputs/smoke")
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)
    device = torch.device(os.environ.get("NS_DEVICE", "cuda"))
    random.seed(0)

    t0 = time.time()
    tok = create_tokenizer(VICUNA)
    model = MindLLM.load_from_checkpoint(
        CKPT, strict=False, encoder=ENCODER, model_id=VICUNA, tokenizer=tok, peft_config=None
    )
    # strict=False is needed because the LM weights come from VICUNA, not the ckpt;
    # make sure the trained encoder and projector really were loaded.
    sd = torch.load(CKPT, map_location="cpu", weights_only=False)["state_dict"]  # trusted own checkpoint
    mine = model.state_dict()
    trained = [k for k in sd if k.startswith(("fmri_encoder.", "projector."))]
    bad = [k for k in trained if k not in mine or not torch.equal(mine[k].cpu().to(sd[k].dtype), sd[k])]
    assert trained and not bad, f"checkpoint weights not loaded: {bad[:5]}"
    print(f"checked {len(trained)} trained tensors against the checkpoint", flush=True)
    del sd
    model.to(device).eval()
    load_s = time.time() - t0
    mem = f", {torch.cuda.memory_allocated() / 2**30:.1f} GiB allocated" if device.type == "cuda" else ""
    print(f"model loaded in {load_s:.0f}s on {device_name(device)}{mem}", flush=True)

    summary = {"gpu": device_name(device), "load_seconds": load_s, "tasks": {}}
    for task in TASKS:
        dm = fMRIInstructionDataModule(tokenizer=tok, task=task, subjects=[args.subject],
                                       group_by_coco=False, num_workers=0, batch_size=1)
        dm.setup("test")
        batches = first_n_batches(dm.test_dataloader(), args.n)
        refs = [flat_refs(b["answers"]) for b in batches]

        preds, secs = run(model, batches, device)

        # wrong-study control: same prompts, voxels rotated by one trial
        voxels = [b["voxels"] for b in batches]
        shuffled = [dict(b, voxels=voxels[(i + 1) % len(voxels)]) for i, b in enumerate(batches)]
        wrong_preds, _ = run(model, shuffled, device)

        res = {
            "n": len(batches),
            "sec_per_draft_mean": sum(secs) / len(secs),
            "sec_per_draft_max": max(secs),
            "scores": score(task, preds, refs),
            "scores_wrong_study": score(task, wrong_preds, refs),
        }
        summary["tasks"][task] = res
        print(task, json.dumps(res), flush=True)
        with open(os.path.join(args.out, f"{task}.jsonl"), "w") as f:
            for b, p, w, r, s in zip(batches, preds, wrong_preds, refs, secs):
                sid = b.get("sample_or_coco_id")
                f.write(json.dumps({"id": str(sid), "pred": p, "pred_wrong_study": w,
                                    "refs": r, "seconds": s}) + "\n")

    if device.type == "cuda":
        summary["peak_gpu_mem_GiB"] = torch.cuda.max_memory_allocated() / 2**30
    elif device.type == "mps":
        summary["peak_gpu_mem_GiB"] = torch.mps.driver_allocated_memory() / 2**30
    with open(os.path.join(args.out, "summary.json"), "w") as f:
        json.dump(summary, f, indent=2)
    print("DONE", json.dumps(summary), flush=True)


if __name__ == "__main__":
    main()
