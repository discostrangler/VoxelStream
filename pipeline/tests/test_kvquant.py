"""CPU tests for pipeline/kvquant.py (nested-codebook KV-cache) on a tiny random Llama.

    $PY_GEN pipeline/tests/test_kvquant.py        (or pytest)
"""
import math
import os
import sys
import time

import torch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from kvquant import NestedKVCache, make_cache, pack, unpack  # noqa: E402
from transformers import LlamaConfig, LlamaForCausalLM  # noqa: E402
from transformers.cache_utils import DynamicCache  # noqa: E402

torch.manual_seed(0)
D = 128  # Vicuna-7B head_dim


def tiny_llama():
    cfg = LlamaConfig(vocab_size=512, hidden_size=256, intermediate_size=512, num_hidden_layers=3,
                      num_attention_heads=2, num_key_value_heads=2, max_position_embeddings=512, pad_token_id=0)
    torch.manual_seed(0)
    m = LlamaForCausalLM(cfg).eval()
    with torch.no_grad():  # sharper attention than the default init, so the cache matters
        for l in m.model.layers:
            l.self_attn.q_proj.weight.mul_(4)
            l.self_attn.k_proj.weight.mul_(4)
    return m


def left_padded(m, lens, seed=1):
    g = torch.Generator().manual_seed(seed)
    L = max(lens)
    ids = torch.randint(1, 512, (len(lens), L), generator=g)
    mask = torch.zeros(len(lens), L, dtype=torch.long)
    for i, n in enumerate(lens):
        mask[i, L - n:] = 1
    emb = m.get_input_embeddings()(ids) * mask[..., None]  # what generate_batched builds: zeros on the left
    return emb, mask


def gen(m, emb, mask, cache=None, n=24):
    kw = {"past_key_values": cache} if cache is not None else {}
    with torch.no_grad():
        return m.generate(inputs_embeds=emb, attention_mask=mask, max_new_tokens=n, do_sample=False, **kw)


def rel_err(a, b):
    return ((a - b).norm() / b.norm()).item()


def test_pack_roundtrip():
    for b in (1, 2, 4, 8):
        c = torch.randint(0, 2 ** b, (3, 2, 5, D), dtype=torch.uint8)
        p = pack(c, b)
        assert p.shape[-1] == D * b // 8
        assert torch.equal(unpack(p, b, D), c), b


def test_window_covers_all_is_exact():
    """No token old enough to quantize -> identical to HF's own cache, padding and all."""
    m = tiny_llama()
    emb, mask = left_padded(m, [40, 25, 33])
    ref = gen(m, emb, mask)
    dyn = gen(m, emb, mask, DynamicCache())
    c = NestedKVCache(D, bits=4, window=128)
    out = gen(m, emb, mask, c)
    assert torch.equal(ref, dyn) and torch.equal(ref, out)
    assert c.get_seq_length() == 40 + 24 - 1 and len(c._qk[0]) == 0


def test_quantized_path_runs_and_tracks_length():
    m = tiny_llama()
    emb, mask = left_padded(m, [70, 50])
    c = NestedKVCache(D, bits=4, window=16, group=16)
    out = gen(m, emb, mask, c, n=30)
    assert out.shape == (2, 30)
    total = 70 + 30 - 1
    for i in range(3):
        q, w = len(c._qk[i]), c.key_cache[i].shape[-2]
        assert q + w == total and 16 <= w < 32 and q % 16 == 0, (q, w)
    assert c.get_seq_length() == total


def llama_like_keys(B=2, H=4, T=256, seed=0):
    """Gaussian keys + a few large constant channels, then RoPE (Llama's outlier-channel pattern)."""
    g = torch.Generator().manual_seed(seed)
    x = torch.randn(B, H, T, D, generator=g)
    lo = [*range(D // 2 - 8, D // 2), *range(D - 8, D)]  # lowest RoPE frequencies, where Llama's outliers sit
    x[..., lo] += 6 * torch.randn(H, 1, len(lo), generator=g)
    inv = 1.0 / (10000 ** (torch.arange(0, D, 2).float() / D))
    ang = torch.arange(T).float()[:, None] * inv[None]
    cos, sin = torch.cat([ang.cos()] * 2, -1), torch.cat([ang.sin()] * 2, -1)
    rot = torch.cat([-x[..., D // 2:], x[..., :D // 2]], -1)
    return x * cos + rot * sin


def roundtrip(c, x):
    st = type(c._qk[0])() if c._qk else None
    from kvquant import _Store
    st = _Store()
    st.append(*c._encode(x))
    return c._decode(st, c.read_bits_k, torch.float32)


def test_reconstruction_error():
    """Error relative to each head's variation around its mean (what attention scores discriminate on)."""
    x = llama_like_keys()
    spread = (x - x.mean(2, keepdim=True)).norm()
    errs = {}
    for name, kw in {"4bit": {}, "4bit_nocenter": {"center": False}, "2bit": {"bits": 2},
                     "4bit_read2": {"read_bits_k": 2}}.items():
        c = NestedKVCache(D, group=64, **{"bits": 4, **kw})
        errs[name] = ((roundtrip(c, x) - x).norm() / spread).item()
    print("relative reconstruction error", {k: round(v, 4) for k, v in errs.items()})
    assert errs["4bit"] < 0.15            # Lloyd-Max 4-bit on a Gaussian: sqrt(0.0095) ~ 0.097
    assert errs["4bit"] < errs["4bit_nocenter"]
    assert errs["2bit"] < 0.50            # sqrt(0.1175) ~ 0.34
    assert errs["4bit_read2"] < 0.55      # nested: 2-bit read of 4-bit codes
    assert errs["4bit"] < errs["4bit_read2"]


def test_logits_close_teacher_forced():
    """Same token stream through exact and quantized caches; compare next-token logits per step."""
    m = tiny_llama()
    emb, mask = left_padded(m, [96, 80], seed=3)
    ref = gen(m, emb, mask, n=40)
    stats = {}
    for name, cache in {"dynamic": DynamicCache(), "nested4": NestedKVCache(D, bits=4, window=16, group=16),
                        "nested2": NestedKVCache(D, bits=2, window=16, group=16)}.items():
        logits = []
        with torch.no_grad():
            pos0 = (mask.cumsum(-1) - 1).clamp(min=0)  # as generate() does for left padding
            o = m(inputs_embeds=emb, attention_mask=mask, past_key_values=cache, position_ids=pos0, use_cache=True)
            logits.append(o.logits[:, -1])
            am = mask
            for t in range(ref.shape[1] - 1):
                am = torch.cat([am, am.new_ones(am.shape[0], 1)], 1)
                pos = (am.cumsum(-1) - 1)[:, -1:]
                o = m(input_ids=ref[:, t:t + 1], attention_mask=am, past_key_values=o.past_key_values,
                      position_ids=pos, use_cache=True)
                logits.append(o.logits[:, -1])
        stats[name] = torch.stack(logits, 1)
    base = stats["dynamic"]
    for name in ("nested4", "nested2"):
        lg = stats[name]
        agree = (lg.argmax(-1) == base.argmax(-1)).float().mean().item()
        cos = torch.nn.functional.cosine_similarity(lg, base, dim=-1).mean().item()
        print(f"{name}: top-1 agreement {agree:.3f}, logit cosine {cos:.5f}, rel err {rel_err(lg, base):.4f}")
        stats[name + "_agree"] = agree
    assert torch.equal(base.argmax(-1), ref)  # sanity: the exact cache reproduces greedy generate
    # a random tiny model has near-flat logits, so top-1 is fragile; the real-model check is bench/kvquant_cpu.py
    assert torch.nn.functional.cosine_similarity(stats["nested4"], base, dim=-1).mean() > 0.98
    assert rel_err(stats["nested4"], base) < rel_err(stats["nested2"], base)


def test_memory_accounting():
    c = NestedKVCache(D, bits=4, window=64, group=64)
    B, H, T = 4, 32, 64 + 512
    k = torch.randn(B, H, T, D, dtype=torch.float16)
    c.update(k, k.clone(), 0)
    nb = c.nbytes()
    per_tok_q = D * 4 / 8 + 2 + 2 * D / 64          # codes + fp16 norm + amortised fp16 group mean
    assert nb["quantized"] == 2 * B * H * 512 * per_tok_q
    assert nb["window"] == 2 * B * H * 64 * D * 2
    assert nb["dynamic_equivalent"] == 2 * B * H * T * D * 2
    print(f"4-bit, 576 tokens: {nb['total'] / nb['dynamic_equivalent']:.3f} of fp16 "
          f"(quantized part {per_tok_q / (2 * D):.3f})")


def test_make_cache_spec():
    assert make_cache(None, D) is None and make_cache("fp16", D) is None
    c = make_cache("nested4:w32:g16:nocenter:k2", D)
    assert (c.bits, c.window, c.group, c.center, c.read_bits_k, c.read_bits_v) == (4, 32, 16, False, 2, 4)
    assert make_cache("nested2", D).bits == 2


def test_decode_overhead():
    m = tiny_llama()
    emb, mask = left_padded(m, [200] * 4)
    for name, cache in {"dynamic": None, "nested4": NestedKVCache(D, window=64, group=64)}.items():
        t = time.time(); gen(m, emb, mask, cache, n=32)
        print(f"{name}: {time.time() - t:.2f} s for 4 x 32 tokens (tiny model, CPU)")


if __name__ == "__main__":
    torch.set_num_threads(max(1, min(8, os.cpu_count() or 1)))
    fails = 0
    for name, f in list(globals().items()):
        if name.startswith("test_") and callable(f):
            try:
                f(); print("PASS", name, flush=True)
            except Exception as e:  # noqa: BLE001
                fails += 1; print("FAIL", name, type(e).__name__, e, flush=True)
    print("SUMMARY", "all passed" if not fails else f"{fails} failed")
    sys.exit(1 if fails else 0)
