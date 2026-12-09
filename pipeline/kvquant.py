"""KV-cache for MindLLM's lm.generate on hiq-serve's nested Lloyd-Max codebooks (reusableCodebook).

Each cached key/value vector (one head, one token) is stored as
    bit-packed codes at `bits` per coordinate  +  one fp16 norm  (+ one fp16 mean per `group` tokens, if centered)
after a fixed random rotation (hiq.nested.NestedQuantizer: rotate, normalise, scalar Lloyd-Max levels).
The codebook (levels + rotation) is data-free and shared by every layer and head: a few KB in all.
Because the levels are nested, codes stored at 4 bits can also be read at 2 bits (`read_bits_k/v`).

Like transformers' QuantizedCache (KIVI-style), the newest `window` tokens stay in full precision; older
tokens are quantized in groups of `group` tokens. Centering (`center=True`) subtracts each group's per-head
mean before quantizing (post-RoPE; it soaks up the slowly rotating outlier channels of Llama keys).

Honest limits: every decode step dequantizes the whole quantized prefix of each layer (accuracy and memory,
not a fused kernel); left-padding positions take part in group means (they are masked in attention anyway).

    from kvquant import NestedKVCache
    cache = NestedKVCache(head_dim=128, bits=4, window=64)
    lm.generate(..., past_key_values=cache)
"""
from __future__ import annotations

import os
import sys
from typing import Any, Dict, Optional, Tuple

import torch
from transformers.cache_utils import DynamicCache

HIQ = os.environ.get("HIQ_SERVE")  # checkout of hiq-serve (nested Lloyd-Max codebooks); not vendored here
if HIQ and HIQ not in sys.path:
    sys.path.insert(0, HIQ)
from hiq.nested import NestedQuantizer  # noqa: E402  (numpy + torch only)


def pack(codes: torch.Tensor, bits: int) -> torch.Tensor:
    """uint8 codes [..., D] -> [..., D*bits/8] bytes. bits in (1, 2, 4, 8)."""
    if bits == 8:
        return codes
    k = 8 // bits
    c = codes.view(*codes.shape[:-1], -1, k).to(torch.uint8)
    out = c[..., 0].clone()
    for i in range(1, k):
        out |= c[..., i] << (bits * i)
    return out


def unpack(packed: torch.Tensor, bits: int, dim: int) -> torch.Tensor:
    if bits == 8:
        return packed
    k, mask = 8 // bits, (1 << bits) - 1
    parts = [(packed >> (bits * i)) & mask for i in range(k)]
    return torch.stack(parts, -1).view(*packed.shape[:-1], dim)


class _Store:
    """Quantized prefix of one tensor (keys or values) of one layer: [B, H, T, ...]."""

    def __init__(self):
        self.codes = self.norms = self.means = None  # packed uint8 [B,H,T,D*b/8], fp16 [B,H,T], fp16 [B,H,T/G,D]

    def __len__(self):
        return 0 if self.codes is None else self.codes.shape[-2]

    def append(self, codes, norms, means):
        cat = lambda a, b: b if a is None else torch.cat([a, b], 2)  # noqa: E731
        self.codes, self.norms = cat(self.codes, codes), cat(self.norms, norms)
        if means is not None:
            self.means = cat(self.means, means)

    def nbytes(self):
        return sum(t.numel() * t.element_size() for t in (self.codes, self.norms, self.means) if t is not None)


class NestedKVCache(DynamicCache):
    """`key_cache` / `value_cache` (DynamicCache's lists) hold only the full-precision recent window."""

    def __init__(self, head_dim: int, bits: int = 4, nested=(2, 4), window: int = 64, group: int = 64,
                 center: bool = True, read_bits_k: Optional[int] = None, read_bits_v: Optional[int] = None,
                 strategy: str = "top_down", anchor_bits: int = 3, seed: int = 42) -> None:
        super().__init__()
        nested = tuple(sorted(set(nested) | {bits}))
        if 8 % bits:
            raise ValueError("bits must be 1, 2, 4 or 8 (bit-packing)")
        if head_dim * bits % 8:
            raise ValueError("head_dim * bits must be a multiple of 8")
        self.q = NestedQuantizer(head_dim, strategy, nested, anchor_bits, seed, None, bits)
        self.head_dim, self.bits, self.window, self.group, self.center = head_dim, bits, window, group, center
        self.read_bits_k, self.read_bits_v = read_bits_k or bits, read_bits_v or bits
        for b in (self.read_bits_k, self.read_bits_v):
            if b not in nested or b > bits:
                raise ValueError(f"cannot read {b} bits from codes stored at {bits} (nested set {nested})")
        self._qk, self._qv = [], []
        self._device = None

    # ---- quantize / dequantize -------------------------------------------
    def _encode(self, x):  # x [B,H,T,D], T a multiple of group
        B, H, T, D = x.shape
        means = None
        x = x.float()
        if self.center:
            g = x.view(B, H, T // self.group, self.group, D)
            means = g.mean(3)
            x = (g - means.unsqueeze(3)).view(B, H, T, D)
            means = means.half()
        codes, norms = self.q.encode(x)
        return pack(codes, self.bits), norms.half(), means

    def _decode(self, st: _Store, read_bits, dtype):
        if not len(st):
            return None
        codes = unpack(st.codes, self.bits, self.head_dim)
        x = self.q.decode(codes, st.norms, bits=read_bits)
        if st.means is not None:
            B, H, T, D = x.shape
            x = (x.view(B, H, T // self.group, self.group, D) + st.means.float().unsqueeze(3)).view(B, H, T, D)
        return x.to(dtype)

    def _flush(self, layer_idx):
        k, v = self.key_cache[layer_idx], self.value_cache[layer_idx]
        n = (k.shape[-2] - self.window) // self.group * self.group
        if n <= 0:
            return
        self._qk[layer_idx].append(*self._encode(k[:, :, :n]))
        self._qv[layer_idx].append(*self._encode(v[:, :, :n]))
        self.key_cache[layer_idx] = k[:, :, n:].contiguous()
        self.value_cache[layer_idx] = v[:, :, n:].contiguous()

    # ---- the Cache interface used by Llama + generate ----------------------
    def update(self, key_states: torch.Tensor, value_states: torch.Tensor, layer_idx: int,
               cache_kwargs: Optional[Dict[str, Any]] = None) -> Tuple[torch.Tensor, torch.Tensor]:
        if self._device != key_states.device:
            self.q.to(key_states.device)
            self._device = key_states.device
        if layer_idx == 0:
            self._seen_tokens += key_states.shape[-2]
        if len(self.key_cache) <= layer_idx:
            self.key_cache.append(key_states)
            self.value_cache.append(value_states)
            self._qk.append(_Store())
            self._qv.append(_Store())
        else:
            self.key_cache[layer_idx] = torch.cat([self.key_cache[layer_idx], key_states], dim=-2)
            self.value_cache[layer_idx] = torch.cat([self.value_cache[layer_idx], value_states], dim=-2)
        # this step attends to the old quantized prefix + the full-precision window (incl. the new tokens);
        # the window is quantized afterwards, so new tokens are exact on the step that produced them
        dk = self._decode(self._qk[layer_idx], self.read_bits_k, key_states.dtype)
        dv = self._decode(self._qv[layer_idx], self.read_bits_v, value_states.dtype)
        k, v = self.key_cache[layer_idx], self.value_cache[layer_idx]
        if dk is not None:
            k, v = torch.cat([dk, k], -2), torch.cat([dv, v], -2)
        self._flush(layer_idx)
        return k, v

    def get_seq_length(self, layer_idx: Optional[int] = 0) -> int:
        if len(self.key_cache) <= layer_idx:
            return 0
        return len(self._qk[layer_idx]) + self.key_cache[layer_idx].shape[-2]

    def to_legacy_cache(self):
        raise NotImplementedError("NestedKVCache has no legacy (tuple) form")

    def reorder_cache(self, beam_idx):
        raise NotImplementedError("beam search is not supported (MindLLM drafts are greedy)")

    # ---- bookkeeping ---------------------------------------------------------
    def nbytes(self) -> Dict[str, int]:
        """Bytes held now, and what the same tokens would take in the window's dtype (a DynamicCache)."""
        quant = sum(s.nbytes() for s in self._qk + self._qv)
        window = sum(t.numel() * t.element_size() for t in self.key_cache + self.value_cache)
        full = 0
        for i, k in enumerate(self.key_cache):
            per_tok = k.shape[0] * k.shape[1] * k.shape[3] * k.element_size()
            full += 2 * per_tok * (len(self._qk[i]) + k.shape[-2])
        return {"quantized": quant, "window": window, "total": quant + window, "dynamic_equivalent": full}


def make_cache(spec: Optional[str], head_dim: int):
    """Worker/CLI spec -> cache or None. 'nested4', 'nested2', 'nested4:w64:g64:nocenter:k2' (k2 = read keys at 2 bits)."""
    if not spec or spec in ("none", "fp16", "dynamic"):
        return None
    parts = spec.split(":")
    if not parts[0].startswith("nested"):
        raise ValueError(f"unknown kv cache spec {spec!r}")
    kw = {"bits": int(parts[0][6:] or 4)}
    for p in parts[1:]:
        if p == "nocenter":
            kw["center"] = False
        elif p[0] == "w":
            kw["window"] = int(p[1:])
        elif p[0] == "g":
            kw["group"] = int(p[1:])
        elif p[0] == "k":
            kw["read_bits_k"] = int(p[1:])
        elif p[0] == "v":
            kw["read_bits_v"] = int(p[1:])
        else:
            raise ValueError(f"unknown option {p!r} in {spec!r}")
    return NestedKVCache(head_dim, **kw)
