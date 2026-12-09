"""Real MindLLM (Vicuna-7B, bf16) on CPU: drafts with HF's own KV-cache vs the nested-codebook cache.

For a handful of subject-1 test requests (captions + QA), one batch, greedy:
  1. free-running drafts per cache spec: exact-match rate vs the fp cache, first divergence token
  2. teacher-forced: the fp drafts fed through each cache, top-1 agreement of every next-token prediction
     (robust to the butterfly effect of a single early flip)
  3. cache bytes at the end vs a DynamicCache of the same tokens

    python bench/kvquant_cpu.py [--n 6] [--new 96] [--specs fp nested4 nested4:w16:g16 ...] [--out FILE]
"""
import argparse
import json
import os
import sys
import time

R = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, f"{R}/pipeline")
import pandas as pd  # noqa: E402
import torch  # noqa: E402
from common import STORE  # noqa: E402

SPECS = ["fp", "nested4", "nested4:w16:g16", "nested4:w16:g16:k2", "nested2:w16:g16"]


def pick(n):
    ref = pd.read_parquet(f"{STORE}/references.parquet")
    ref = ref[(ref.subject == 1) & (ref.split == "test")]
    want = {"coco-caption": (n + 1) // 2, "coco-qa": n // 3, "a-okvqa": n - (n + 1) // 2 - n // 3}
    rows = pd.concat([ref[ref.task == t].head(k) for t, k in want.items() if k > 0])
    return [{"subject": 1, "split": r.split, "sample": r.sample, "task": r.task, "chat_idx": int(r.chat_idx)}
            for r in rows.itertuples()]


def left_pack(mm, b):
    """generate_batched's inputs (left-padded embeddings + mask), for teacher forcing."""
    fmri = mm.forward(**b, return_fmri_tokens=True)
    chat = b["prompt"]
    emb, mask, _, _, _ = mm.prepare_multimodal_inputs(chat["input_ids"], chat["attention_mask"], None, fmri)
    n = mask.sum(1); L = int(n.max())
    e = emb.new_zeros(emb.size(0), L, emb.size(2)); m = mask.new_zeros(emb.size(0), L)
    for i in range(emb.size(0)):
        e[i, L - n[i]:] = emb[i, mask[i].bool()]; m[i, L - n[i]:] = 1
    return e, m


def teacher_forced(lm, e, m, toks, cache):
    """Next-token argmax at every position of `toks` [B, T] (fp drafts, right-padded with pad)."""
    from transformers.cache_utils import DynamicCache
    cache = cache if cache is not None else DynamicCache()
    pos = (m.cumsum(-1) - 1).clamp(min=0)
    o = lm(inputs_embeds=e, attention_mask=m, position_ids=pos, past_key_values=cache, use_cache=True)
    preds, am = [o.logits[:, -1].argmax(-1)], m
    for t in range(toks.shape[1] - 1):
        am = torch.cat([am, am.new_ones(am.shape[0], 1)], 1)
        o = lm(input_ids=toks[:, t:t + 1], attention_mask=am, position_ids=(am.cumsum(-1) - 1)[:, -1:],
               past_key_values=o.past_key_values, use_cache=True)
        preds.append(o.logits[:, -1].argmax(-1))
    return torch.stack(preds, 1), cache


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=6)
    ap.add_argument("--new", type=int, default=96, help="max_new_tokens")
    ap.add_argument("--specs", nargs="+", default=SPECS)
    ap.add_argument("--out", default=f"{R}/bench/out/kvquant_cpu.json")
    args = ap.parse_args()
    args.out = os.path.abspath(args.out)  # Model() chdirs into MindLLM/
    torch.set_num_threads(len(os.sched_getaffinity(0)))
    from generator import Model, ScanStore
    from lightning.pytorch.utilities import move_data_to_device
    from kvquant import make_cache
    t = time.time()
    M = Model([1], kv="", device="cpu")
    mm, lm, tok = M.model, M.model.lm, M.model.tokenizer
    head_dim = lm.config.hidden_size // lm.config.num_attention_heads
    print(f"model loaded in {time.time() - t:.0f} s on cpu, {torch.get_num_threads()} threads, head_dim {head_dim}", flush=True)
    reqs = pick(args.n)
    scans = ScanStore()
    b = move_data_to_device(M.prompter.batch([(r, scans.get(r["subject"], r["split"], r["sample"])) for r in reqs]), M.device)
    pad = lm.generation_config.pad_token_id
    res = {"requests": reqs, "max_new_tokens": args.new, "specs": {}}
    with torch.no_grad():
        e, m = left_pack(mm, b)
        res["prompt_tokens"] = m.sum(1).tolist()
        print("prompt tokens", res["prompt_tokens"], flush=True)
        drafts, ref_toks = {}, None
        for spec in args.specs:
            t = time.time()
            cache = make_cache(None if spec == "fp" else spec, head_dim)
            toks = mm.generate_batched(max_new_tokens=args.new, kv_cache=cache, **b)
            dt = time.time() - t
            texts = [s.strip() for s in tok.batch_decode(toks, skip_special_tokens=True)]
            drafts[spec] = (toks, texts)
            r = {"seconds": round(dt, 1), "drafts": texts}
            if cache is not None:
                r["bytes"] = cache.nbytes()
                r["quantized_tokens_layer0"] = len(cache._qk[0])
                r["window_tokens_layer0"] = cache.key_cache[0].shape[-2]
            if spec == "fp":
                L = max(len(x) for x in toks)
                ref_toks = torch.tensor([x + [pad] * (L - len(x)) for x in toks])
            else:
                ft = drafts["fp"][0]
                r["exact_match"] = sum(a == c for a, c in zip(texts, drafts["fp"][1])) / len(texts)
                r["first_divergence"] = [next((i for i, (x, y) in enumerate(zip(a, c)) if x != y),
                                              None if len(a) == len(c) else min(len(a), len(c))) for a, c in zip(toks, ft)]
            res["specs"][spec] = r
            print(json.dumps({spec: {k: v for k, v in r.items() if k != "drafts"}}), flush=True)
        # teacher-forced agreement on the fp drafts
        valid = ref_toks != pad
        for spec in args.specs:
            t = time.time()
            pred, cache = teacher_forced(lm, e, m, ref_toks, make_cache(None if spec == "fp" else spec, head_dim))
            agree = ((pred == ref_toks) & valid).sum().item() / valid.sum().item()
            res["specs"][spec]["teacher_forced_top1"] = round(agree, 4)
            if spec != "fp":
                res["specs"][spec]["bytes_teacher_forced"] = cache.nbytes()
            print(f"teacher-forced {spec}: top-1 agreement {agree:.4f} ({time.time() - t:.0f} s)", flush=True)
    for i, r in enumerate(reqs):
        print(f"\n[{r['task']} {r['sample']}]")
        for spec in args.specs:
            print(f"  {spec:22s} {res['specs'][spec]['drafts'][i][:160]}")
    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    json.dump(res, open(args.out, "w"), indent=1)
    print("\nwrote", args.out)


if __name__ == "__main__":
    main()
