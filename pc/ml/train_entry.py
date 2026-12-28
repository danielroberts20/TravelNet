"""Runs one model's train() in the training container. The other end is server/app/ml/core/pc_train.py.

Reads job.json, frames/ and code/ from the job folder; writes out/result.json and the model file. A failure is recorded
as the error's type and place, never its message, which could quote the data. The full traceback goes to the log.
"""
import hashlib
import importlib
import json
import sys
import time
import traceback
from pathlib import Path

import pandas as pd


def read_frame(path: Path, dtypes: dict) -> pd.DataFrame:
    """The frame as the Pi had it. Only empty cells are missing: 'NA' is a country code."""
    dates = [c for c, t in dtypes.items() if t.startswith("datetime64")]
    frame = pd.read_csv(path, dtype={c: t for c, t in dtypes.items() if c not in dates}, parse_dates=dates,
                        keep_default_na=False, na_values=[""])
    return frame.astype({c: dtypes[c] for c in dates})


def train(job_dir: Path, job: dict) -> dict:
    sys.path.insert(0, str(job_dir / "code"))
    from ml.core import onnx
    module, function = job["train"]
    started = time.monotonic()
    print(f"Reading data for {module}")
    frames = {name: read_frame(job_dir / "frames" / f"{name}.csv.gz", dtypes) for name, dtypes in job["frames"].items()}
    print("Training on " + ", ".join(f"{name}: {len(frame)} rows" for name, frame in frames.items()))
    result = getattr(importlib.import_module(module), function)(frames, job_dir / "out")
    print(f"Trained in {time.monotonic() - started:.0f} s")
    sha256 = None
    if result.artefact:
        sha256 = hashlib.sha256((job_dir / "out" / result.artefact).read_bytes()).hexdigest()
        if result.artefact.endswith(".onnx") and result.artefact not in onnx.checked:
            raise RuntimeError("The ONNX file was not written by ml.core.onnx.save, so it was never checked")
    return {"scores": result.scores, "simple_scores": result.simple_scores, "params": result.params,
            "days_used": result.days_used, "features_used": result.features_used, "artefact": result.artefact,
            "sha256": sha256}


def main(job_dir: Path) -> int:
    job = json.loads((job_dir / "job.json").read_text())
    try:
        result = train(job_dir, job)
        text = json.dumps({**result, "data_hash": job["data_hash"]}, default=float)
    except Exception as exc:
        traceback.print_exc()
        where = traceback.extract_tb(exc.__traceback__)[-1]
        text = json.dumps({"error": f"{type(exc).__name__} at {Path(where.filename).name}:{where.lineno}",
                           "data_hash": job["data_hash"]})
    (job_dir / "out" / "result.json").write_text(text)
    return 0


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1])))
