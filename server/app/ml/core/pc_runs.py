"""
ml/core/pc_runs.py
~~~~~~~~~~~~~~~~~~
MLflow on the GPU PC, through the helper already there (pc/wsl/mlflow_runs.py): record a job, and copy the runs the Pi
does not have into ml_runs. Settings, scores and counts only. Nothing here may fail a job: a problem is logged as a
warning and shown in the flow's result.
"""
from __future__ import annotations

import json
import logging
from datetime import datetime, timezone

from compute.pc_job import PcShell, pack

HELPER = "$HOME/services/.venv/bin/python $HOME/services/mlflow/mlflow_runs.py"
RESULT_FIELDS = ("scores", "simple_scores", "counts", "sha256", "data_hash")
HAND_RUN_PREFIX = "mlflow:"            # keeps a hand-run experiment apart from the job of the same name
logger = logging.getLogger(__name__)


def record(shell: PcShell, model: str, version, settings: dict, result: dict, log=logger) -> str | None:
    """Log one finished job. Returns its MLflow run ID, or None when that failed."""
    kept = {k: result[k] for k in RESULT_FIELDS if result.get(k)}
    if result.get("error"):
        kept["error"] = True                               # the helper marks the run failed; the text stays here
    files = {"job.json": json.dumps({"model": model, "version": version, "settings": settings}).encode(),
             "out/result.json": json.dumps(kept).encode()}
    try:
        out = shell.run(f'd=$(mktemp -d) && tar xzf - -C "$d" && {HELPER} log "$d"; s=$?; rm -rf "$d"; exit $s',
                        stdin=pack(files))
        return out.split()[-1]
    except Exception as exc:
        log.warning("MLflow did not record the %s job: %s", model, exc)
        return None


def _time(ms) -> str | None:
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ") if ms else None


def _row(run: dict) -> dict:
    ours = "travelnet.job" in run["tags"]
    simple = {k.removeprefix("simple_"): v for k, v in run["metrics"].items() if k.startswith("simple_")}
    scores = {k: v for k, v in run["metrics"].items() if not k.startswith("simple_")}
    return {"model": run["experiment"] if ours else HAND_RUN_PREFIX + run["experiment"],
            "version": run["params"].get("version", "-") if ours else "-",
            "status": "success" if run["status"] == "FINISHED" else "failed",
            "compute_host": "pc", "started_at": _time(run["start_time"]), "finished_at": _time(run["end_time"]),
            # Settings of hand-run experiments are not copied: Trevor can read ml_runs.
            "params_json": json.dumps(run["params"] if ours else {"name": run["name"]}, sort_keys=True),
            "scores_json": json.dumps({"model": scores, "simple": simple}, sort_keys=True),
            "mlflow_run_id": run["run_id"], "notes": "Copied from MLflow on the PC."}


def copy_new(conn, shell: PcShell, log=logger) -> int | None:
    """Add the finished MLflow runs ml_runs does not have. They never serve. Returns how many, None on a failure."""
    try:
        runs = json.loads(shell.run(f"{HELPER} export"))
        have = {r[0] for r in conn.execute("SELECT mlflow_run_id FROM ml_runs WHERE mlflow_run_id IS NOT NULL")}
        rows = [_row(r) for r in runs if r["run_id"] not in have]
        for row in rows:
            conn.execute(f"INSERT INTO ml_runs ({', '.join(row)}) VALUES ({', '.join('?' * len(row))})",
                         list(row.values()))
        conn.commit()
        return len(rows)
    except Exception as exc:
        conn.rollback()
        log.warning("The MLflow runs were not copied from the PC: %s", exc)
        return None
