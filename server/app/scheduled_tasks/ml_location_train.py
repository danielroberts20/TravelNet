"""
scheduled_tasks/ml_location_train.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Train the location models on the GPU PC. Weekly, train() runs inside the photo job's PC session (describe_photos.py);
this flow is the same by hand, for all models that are ready or those named. With check_only=true it trains a small model on
made-up data instead, to prove the way to the PC and back.
"""
from __future__ import annotations

from config.editable import load_overrides
load_overrides()

import shutil

from prefect import flow, get_run_logger

import config.general as cfg
from compute.pc_job import PcError, PcShell, PcUnavailable, pc_session
from database.connection import get_conn
from ml.core import pc_runs, runner, store
from ml.core.pc_train import PcTrainer
from notifications import log_on_success, notify_on_completion, record_flow_result, send_notification

LEASE_REASON = "location model training"
MISSES_BEFORE_ALERT = 3


def lease_hours(models: int) -> float:
    """Time for every model to reach its limit, and half an hour to build the image."""
    return models * float(cfg.LOC_TRAIN_TIMEOUT_MINUTES) / 60 + 0.5


def train(conn, names: list[str], log) -> dict:
    """Train these models inside an open pc_session() and copy the PC's MLflow runs. A model that fails is in the
    outcomes, its error in ml_model_status."""
    with PcShell() as shell:
        outcomes = runner.run_train(names, conn=conn, trainer=PcTrainer(shell, log))
        copied = pc_runs.copy_new(conn, shell, log)
    store.record_session(conn, "success", outcomes)
    conn.commit()
    return {"models": outcomes, "mlflow_runs_copied": copied}


def raise_failures(outcomes: dict) -> None:
    """Fail the flow, once the rest of its work is done, when a model could not be trained."""
    if failed := runner.failures(outcomes):
        raise PcError(f"Training failed for {', '.join(failed)}. See ml_model_status.last_error.")


def record_miss(conn, error: Exception, log) -> dict:
    """The PC could not be reached: write it down, and push once it has happened three times in a row."""
    misses = store.record_session(conn, "failed", {"missed": str(error)})
    conn.commit()
    log.warning("Training skipped: %s (%d in a row)", error, misses)
    if misses >= MISSES_BEFORE_ALERT:
        send_notification(title="Location models not trained",
                          body=f"The PC could not be reached {misses} times in a row. {error}")
    return {"missed": str(error), "in_a_row": misses}


def check(conn, log) -> dict:
    """Train the made-up model on the PC, predict with it here, then remove all but its ml_runs row."""
    from ml.location.pc_check.spec import SPEC
    folder = runner.ARTEFACT_ROOT / SPEC.name
    with PcShell() as shell:
        try:
            outcome = runner.run_train(conn=conn, models=[SPEC], trainer=PcTrainer(shell, log))[SPEC.name]
            run = conn.execute("SELECT id, artefact_path, mlflow_run_id, notes FROM ml_runs WHERE model = ? "
                               "ORDER BY id DESC LIMIT 1", (SPEC.name,)).fetchone()
            if outcome != "promoted":
                raise PcError(f"The check model was {outcome}: {run['notes']}")
            frames = SPEC.build(conn, None)
            score = SPEC.score([r["value"] for r in SPEC.predict(run["artefact_path"], frames)], frames["days"]["y"])
        finally:
            store.forget(conn, SPEC.name)
            conn.commit()
            shutil.rmtree(folder, ignore_errors=True)
        copied = pc_runs.copy_new(conn, shell, log)
    return {"run_id": run["id"], "mlflow_run_id": run["mlflow_run_id"], "score_on_the_pi": score,
            "mlflow_runs_copied": copied}


@flow(name="ML Location Train", on_failure=[notify_on_completion], on_crashed=[notify_on_completion],
      on_completion=[log_on_success])
def ml_location_train_flow(models: list[str] | None = None, check_only: bool = False) -> dict:
    log = get_run_logger()
    with get_conn() as conn:
        names = [] if check_only else runner.due(models, conn=conn)
        if not names and not check_only:
            result = {"models": {}, "reason": "No model is ready to train"}
        else:
            try:
                with pc_session(conn, LEASE_REASON, source="training", hours=lease_hours(max(1, len(names))),
                                wait_minutes=float(cfg.PHOTO_DESC_WAKE_WAIT_MINUTES), log=log) as session:
                    result = check(conn, log) if check_only else train(conn, names, log)
                result["power"] = session.power
            except PcUnavailable as exc:
                if check_only:
                    raise
                result = record_miss(conn, exc, log)
    log.info("Location training: %s", result)
    record_flow_result(result)
    raise_failures(result.get("models") or {})
    return result
