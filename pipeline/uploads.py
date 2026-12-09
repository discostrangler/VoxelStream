"""Scans uploaded through the review app (split "upload"), next to the packaged catalog scans.

An uploaded scan is one subject's voxel vector, stored as
    store/uploads/subject_{s}/{sample}.npy     float32, shape (1, n_voxels)  (row 0, like a catalog scan file)
    store/uploads/subject_{s}/{sample}.json    sha256 of the float32 bytes, n_voxels, task, question, choices
The sample id is "up" + 12 hex characters. The sidecar carries the question, because an uploaded scan has
no instruction record in store/prompts.pkl: the prompt is built from MindLLM's own templates (chat()).

Used by the validator (check), the GPU worker (ScanStore.get and the prompter, through path/meta/chat) and
the review app (save).
"""
import hashlib
import json
import os
import re
import time
import uuid

from common import MANIFEST, STORE, TASKS

SPLIT = "upload"
DIR = os.environ.get("NS_UPLOADS", f"{STORE}/uploads")
SAMPLE_RE = re.compile(r"^up[0-9a-f]{12}$")
# MindLLM's instruction templates, as in store/prompts.pkl (the a-okvqa wording is copied exactly)
TEMPLATES = {
    "coco-caption": "<fMRI>\nPlease describe the fMRI as simply as possible.",
    "coco-caption-previous": "<fMRI>\nPlease describe the fMRI the subject saw previously.",
    "coco-qa": "<fMRI>\n{question}\nAnswer the question with a short phrase.",
    "a-okvqa": "<fMRI>\n{question}\nMultiple Choices:\n{choices}\n\nAnswer with option's letter from the given choices "
               "and provide explanation for your choice.",
}
NEEDS_QUESTION = {"coco-qa", "a-okvqa"}
_voxels = None


def n_voxels(subject):
    """Voxels per scan for each subject, from the catalog manifest (every scan of a subject has the same count)."""
    global _voxels
    if _voxels is None:
        import pandas as pd
        m = pd.read_parquet(MANIFEST, columns=["subject", "n_voxels"])
        _voxels = {int(s): int(n) for s, n in m.groupby("subject").n_voxels.first().items()}
    return _voxels.get(int(subject))


def path(subject, sample):
    return f"{DIR}/subject_{int(subject)}/{sample}.npy"


def meta(subject, sample):
    """The sidecar, or None if the sample id is malformed or was never uploaded."""
    if not SAMPLE_RE.match(str(sample or "")):
        return None
    p = path(subject, sample)[:-4] + ".json"
    try:
        return json.load(open(p))
    except (OSError, ValueError):
        return None


def check(subject, sample, task):
    """The validator's scan + item checks for an uploaded scan: None if servable, else the rejection reason."""
    m = meta(subject, sample)
    if m is None or not os.path.exists(path(subject, sample)):
        return "scan_not_found"
    if m.get("task") != task or (task in NEEDS_QUESTION and not m.get("question")):
        return "unknown_item"
    return None


def chat(subject, sample):
    """The chat record MindLLM's process_sample expects; the assistant turn is empty (dropped for generation)."""
    m = meta(subject, sample)
    if m is None:
        raise LookupError("scan_not_in_manifest")
    choices = "\n".join(f"{'ABCD'[i]}. {c}" for i, c in enumerate(m.get("choices") or []))
    user = TEMPLATES[m["task"]].format(question=m.get("question") or "", choices=choices)
    return {"chat": [{"role": "user", "content": user}, {"role": "assistant", "content": ""}], "answers": None,
            "from": m["task"], "split": SPLIT}


def validate(subject, vox, task, question=None, choices=None):
    """Checks before anything is stored; returns (float32 vector, cleaned question, cleaned choices) or raises ValueError."""
    import numpy as np
    want = n_voxels(subject)
    if want is None:
        raise ValueError(f"unknown subject {subject}: MindLLM is trained on subjects 1 to 8")
    if task not in TASKS:
        raise ValueError(f"unknown draft type {task}")
    v = np.asarray(vox, dtype=np.float32).reshape(-1)
    if v.size != want:
        raise ValueError(f"subject {subject} scans have {want:,} visual-cortex voxels; this file has {v.size:,}")
    if not np.isfinite(v).all():
        raise ValueError(f"{int((~np.isfinite(v)).sum())} voxel values are NaN or infinite")
    if float(v.std()) == 0.0:
        raise ValueError("every voxel has the same value: this is not a scan")
    question = (question or "").strip()[:300]
    choices = [c.strip()[:120] for c in (choices or []) if c and c.strip()][:4]
    if task in NEEDS_QUESTION and not question:
        raise ValueError("this draft type needs a question")
    if task == "a-okvqa" and len(choices) < 2:
        raise ValueError("a multiple-choice question needs at least two choices")
    return v, question or None, choices or None


def save(subject, vox, task, question=None, choices=None, filename=None, uploader=None):
    """Store a validated scan; returns the new sample id."""
    import numpy as np
    v, question, choices = validate(subject, vox, task, question, choices)
    sample = "up" + uuid.uuid4().hex[:12]
    p = path(subject, sample)
    os.makedirs(os.path.dirname(p), exist_ok=True)
    np.save(p, v[None, :])
    m = {"subject": int(subject), "sample": sample, "sha256": hashlib.sha256(v.tobytes()).hexdigest(),
         "n_voxels": int(v.size), "task": task, "question": question, "choices": choices,
         "filename": filename, "uploader": uploader, "created_ts": time.time(),
         "stats": {"mean": float(v.mean()), "std": float(v.std()), "min": float(v.min()), "max": float(v.max())}}
    tmp = p[:-4] + ".json.tmp"
    json.dump(m, open(tmp, "w"))
    os.replace(tmp, p[:-4] + ".json")   # the sidecar appears last and atomically: check() never sees half a scan
    return sample
