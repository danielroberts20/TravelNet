"""
ml/core/pc_train.py
~~~~~~~~~~~~~~~~~~~
Runs a model's train() on the GPU PC: the job folder, what comes back, and the MLflow record of it (ml/core/pc_runs.py).
pc/ml/train_entry.py is the other end.

    job/  job.json  frames/<name>.csv.gz  code/ml/...        out/  result.json  and the artefact

The PC gets the model's own model.py and the pure parts of ml/core, nothing else of TravelNet.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import logging
from pathlib import Path

import config.general as cfg
from compute.pc_job import PcError, PcShell, ensure_image, run_job
from ml.core import pc_runs
from ml.core.spec import ModelSpec, TrainResult

APP = Path(__file__).resolve().parents[2]
SHARED_CODE = ("ml/__init__.py", "ml/core/__init__.py", "ml/core/spec.py", "ml/core/evaluate.py", "ml/core/onnx.py")
ARTEFACT_SUFFIXES = (".onnx", ".npz", ".csv.gz")           # no pickle


class TrainingFailed(PcError):
    def __init__(self, message: str, mlflow_run_id: str | None):
        super().__init__(message)
        self.mlflow_run_id = mlflow_run_id


def code_files(spec: ModelSpec) -> dict[str, bytes]:
    module = Path(*spec.train.__module__.split("."))
    paths = {*SHARED_CODE, f"{module}.py", *(f"{p}/__init__.py" for p in module.parents if p.parts),
             *(str(p.relative_to(APP)) for p in (APP / "ml" / "nn").glob("*.py"))}
    return {f"code/{p}": (APP / p).read_bytes() for p in sorted(paths)}


def job_files(spec: ModelSpec, frames: dict, data_hash: str) -> dict[str, bytes]:
    job = {"model": spec.name, "version": spec.version, "data_hash": data_hash,
           "train": [spec.train.__module__, spec.train.__name__],
           "frames": {name: {c: str(t) for c, t in f.dtypes.items()} for name, f in frames.items()}}
    files = {"job.json": json.dumps(job).encode(), **code_files(spec)}
    for name, frame in frames.items():
        files[f"frames/{name}.csv.gz"] = gzip.compress(frame.to_csv(index=False).encode())
    return files


def _keep_artefact(result: dict, out: dict[str, bytes], out_dir: Path) -> None:
    name = result["artefact"]
    if name not in out or not name.endswith(ARTEFACT_SUFFIXES):
        raise PcError("The job's model file is missing or not a kind that is accepted")
    if hashlib.sha256(out[name]).hexdigest() != result["sha256"]:
        raise PcError("The job's model file does not match its checksum")
    (out_dir / name).write_bytes(out[name])


class PcTrainer:
    """The trainer run_train() uses inside a pc_session(). The image is checked, and built if needed, once."""

    host = "pc"

    def __init__(self, shell: PcShell, log=logging.getLogger(__name__)):
        self.shell, self.log = shell, log
        self._image = None

    def __call__(self, spec: ModelSpec, frames: dict, out_dir: Path, data_hash: str) -> TrainResult:
        self._image = self._image or ensure_image(self.shell, self.log)
        out = run_job(self.shell, self._image, job_files(spec, frames, data_hash),
                      timeout_s=int(float(cfg.LOC_TRAIN_TIMEOUT_MINUTES) * 60), gpu=spec.gpu, log=self.log)
        result = json.loads(out["result.json"])
        run_id = pc_runs.record(self.shell, spec.name, spec.version, result.get("params") or {}, result, self.log)
        if result.get("error"):
            raise TrainingFailed(f"Training failed on the PC: {result['error']}", run_id)
        if result["artefact"]:
            _keep_artefact(result, out, out_dir)
        return TrainResult(result["scores"], result["simple_scores"], result["artefact"], result["params"],
                           result["days_used"], result["features_used"], run_id)
