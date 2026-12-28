"""
ml/core/onnx.py
~~~~~~~~~~~~~~~
Trained models travel as ONNX files. save() is called by a model's train() on the PC (it needs skl2onnx) and proves the
file gives the same answers as scikit-learn. predict() is what runs on the Pi. Pure, so it can be shipped to the PC.
"""
from __future__ import annotations

from pathlib import Path

import numpy as np

TOLERANCE = 1e-5
checked: set[str] = set()              # file names save() has proved; train_entry.py refuses an ONNX file not in here


class OnnxMismatch(RuntimeError):
    pass


def save(model, held_out, path: Path) -> None:
    """Write a fitted scikit-learn model as ONNX and check it on held-out rows (up to TOLERANCE, relative for values
    above 1). Classifiers give class probabilities."""
    from skl2onnx import to_onnx
    x = np.asarray(held_out, dtype=np.float32)
    if not len(x):
        raise ValueError("Checking the ONNX file needs held-out rows")
    classifier = hasattr(model, "predict_proba")
    path.write_bytes(to_onnx(model, x[:1], options={"zipmap": False} if classifier else None).SerializeToString())
    expected = model.predict_proba(x) if classifier else model.predict(x)
    if not np.allclose(predict(path, x), expected, rtol=TOLERANCE, atol=TOLERANCE):
        raise OnnxMismatch(f"The ONNX file disagrees with scikit-learn on {len(x)} held-out rows")
    checked.add(path.name)


def verify(source, x, expected, tolerance: float = TOLERANCE * 10) -> None:
    """Check that an exported network (bytes or a load()ed session) gives `expected` as its first output for `x`. For
    the networks save() cannot write, which are not scikit-learn's."""
    session = load(source) if isinstance(source, bytes) else source
    got = session.run(None, {session.get_inputs()[0].name: np.asarray(x, dtype=np.float32)})[0]
    if not np.allclose(got, expected, rtol=tolerance, atol=tolerance):
        raise OnnxMismatch(f"The ONNX file disagrees with the trained network on {len(x)} rows")


def load(source: Path | str | bytes):
    """A session from an ONNX file, or from its bytes."""
    import onnxruntime
    options = onnxruntime.SessionOptions()
    options.intra_op_num_threads = 1                       # the Pi runs other things too
    return onnxruntime.InferenceSession(source if isinstance(source, bytes) else str(source), options, providers=["CPUExecutionProvider"])


def predict(model, x) -> np.ndarray:
    """One value per row (regressor) or one row of class probabilities (classifier). `model` is a path or a load()ed
    session. The runner has already checked the file's checksum."""
    session = load(model) if isinstance(model, (str, Path)) else model
    out = session.run(None, {session.get_inputs()[0].name: np.asarray(x, dtype=np.float32)})[-1]
    return out.ravel() if out.ndim == 2 and out.shape[1] == 1 else out
