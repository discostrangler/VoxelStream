"""Subject-aware batching (no GPU): python pipeline/tests/test_generator.py"""
import os
import sys
import types
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import generator as G  # noqa: E402

reqs = [({"subject": s, "id": i}, None) for i, s in enumerate([1, 2, 1, 3, 2, 1, 1, 1, 2])]


def test_subject_batches():
    assert G.subject_batches(reqs, 2) == [[0, 2], [5, 6], [7], [1, 4], [8], [3]]
    assert G.subject_batches(reqs) == [[0, 2, 5, 6, 7], [1, 4, 8], [3]]
    flat = sorted(i for b in G.subject_batches(reqs, 3) for i in b)
    assert flat == list(range(len(reqs)))                              # every request exactly once
    assert G.subject_batches([], 4) == []


def test_generate_returns_request_order_and_single_subject_passes():
    passes = []
    m = G.Model.__new__(G.Model)                                       # no checkpoint, no GPU
    m.device = "cpu"
    m.torch = types.SimpleNamespace(no_grad=lambda: open(os.devnull), cuda=types.SimpleNamespace(synchronize=lambda: None))
    m.prompter = types.SimpleNamespace(batch=lambda rv: {"reqs": [r for r, _ in rv]})

    def generate_batched(reqs):
        assert len({r["subject"] for r in reqs}) == 1, "one subject per GPU pass"
        passes.append(len(reqs))
        return [r["id"] for r in reqs]
    m.model = types.SimpleNamespace(generate_batched=generate_batched,
                                    tokenizer=types.SimpleNamespace(batch_decode=lambda t, **k: [f"draft{i}" for i in t]))
    out = m.generate(reqs, max_batch=2)
    assert out == [f"draft{i}" for i in range(len(reqs))], out
    assert passes == [2, 2, 1, 2, 1, 1]


def test_fail_every_wraps_any_model():
    class M:
        gpu = "x"
        def generate(self, reqs, max_batch=None):
            return ["d"] * len(reqs)
    m = G.FailEvery(M(), 3)
    assert m.gpu == "x" and m.generate([1, 2]) == ["d", "d"] and m.generate([1]) == ["d"]
    try:
        m.generate([1]); raise AssertionError("third call should fail")
    except RuntimeError:
        pass
    assert m.generate([1]) == ["d"]


if __name__ == "__main__":
    import lightning.pytorch.utilities  # noqa: F401  (what Model.generate imports)
    for n, f in sorted(globals().items()):
        if n.startswith("test_"):
            f(); print("ok", n)
