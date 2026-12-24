#!/home/compute/services/.venv/bin/python
"""MLflow on the compute PC. TravelNet's training jobs and hand-run experiments share one SQLite store, written
directly: no server has to run. TravelNet records settings, scores and counts only, never data or model text.

  mlflow_runs.py init                 create the experiments (safe to repeat)
  mlflow_runs.py log JOB_DIR          record a finished job from job.json and out/result.json; prints the run ID
  mlflow_runs.py export [--since MS]  finished runs as JSON, for the Pi to copy

It runs on the PC outside the training container, which has no network and cannot reach the store.
"""
from __future__ import annotations

import argparse
import json
import math
import os
from pathlib import Path

from mlflow.entities import Metric, Param, RunTag, ViewType
from mlflow.tracking import MlflowClient

HOME = Path(os.environ.get("TRAVELNET_MLFLOW_HOME", Path.home() / "services" / "mlflow"))
EXPERIMENTS = ("loc_novelty", "loc_routine", "loc_place_clusters", "loc_place_types", "loc_transport", "loc_phases",
               "loc_settling", "loc_destinations", "loc_embeddings", "photo_descriptions")


def client() -> MlflowClient:
    HOME.mkdir(parents=True, exist_ok=True)
    return MlflowClient(tracking_uri=f"sqlite:///{HOME / 'mlflow.db'}")


def experiment_id(c: MlflowClient, name: str) -> str:
    """The experiment's ID, creating it with a fixed artifact folder (the default is the current directory)."""
    found = c.get_experiment_by_name(name)
    if found:
        return found.experiment_id
    return c.create_experiment(name, artifact_location=(HOME / "mlartifacts" / name).as_uri())


def _numbers(values: dict, prefix: str = "") -> dict:
    return {prefix + k: float(v) for k, v in values.items()
            if isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)}


def log_job(c: MlflowClient, job_dir: Path) -> str:
    job = json.loads((job_dir / "job.json").read_text())
    result = json.loads((job_dir / "out" / "result.json").read_text())
    run = c.create_run(experiment_id(c, job["model"]), run_name=f"{job['model']} v{job['version']}")
    params = {"version": job["version"], **{k: v for k, v in (job.get("settings") or {}).items()
                                           if isinstance(v, (str, int, float, bool))}}
    metrics = {**_numbers(result.get("scores") or {}), **_numbers(result.get("simple_scores") or {}, "simple_"),
               **_numbers(result.get("counts") or {}, "count_")}
    tags = {"travelnet.job": "true", **{f"travelnet.{k}": str(result[k]) for k in ("sha256", "data_hash") if result.get(k)}}
    c.log_batch(run.info.run_id, metrics=[Metric(k, v, run.info.start_time, 0) for k, v in metrics.items()],
                params=[Param(k, str(v)) for k, v in params.items()], tags=[RunTag(k, v) for k, v in tags.items()])
    c.set_terminated(run.info.run_id, "FAILED" if result.get("error") else "FINISHED")
    return run.info.run_id


def export(c: MlflowClient, since_ms: int = 0) -> list[dict]:
    """Every run that ended after since_ms, in every experiment, hand-run ones included."""
    names = {e.experiment_id: e.name for e in c.search_experiments()}
    out, token = [], None
    while True:
        page = c.search_runs(list(names), filter_string=f"attributes.end_time > {int(since_ms)}",
                             run_view_type=ViewType.ACTIVE_ONLY, max_results=500, page_token=token)
        for r in page:
            out.append({"experiment": names[r.info.experiment_id], "run_id": r.info.run_id, "name": r.info.run_name,
                        "status": r.info.status, "start_time": r.info.start_time, "end_time": r.info.end_time,
                        "params": r.data.params, "metrics": r.data.metrics,
                        "tags": {k: v for k, v in r.data.tags.items() if not k.startswith("mlflow.")}})
        token = page.token
        if not token:
            return out


def main(argv=None) -> None:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = p.add_subparsers(dest="command", required=True)
    sub.add_parser("init")
    sub.add_parser("log").add_argument("job_dir", type=Path)
    sub.add_parser("export").add_argument("--since", type=int, default=0)
    args = p.parse_args(argv)
    c = client()
    if args.command == "init":
        for name in EXPERIMENTS:
            experiment_id(c, name)
        print(f"{len(EXPERIMENTS)} experiments ready in {HOME / 'mlflow.db'}")
    elif args.command == "log":
        print(log_job(c, args.job_dir))
    else:
        print(json.dumps(export(c, args.since)))


if __name__ == "__main__":
    main()
