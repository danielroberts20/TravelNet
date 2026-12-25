"""
scheduled_tasks/ml_location_daily.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Daily, before the daily summary: rebuild the location feature layer for the last 7 days, mark trip phases, then run the location models.
Run with `since` (YYYY-MM-DD) to backfill.
"""
from config.editable import load_overrides
load_overrides()

from datetime import datetime, timedelta, timezone

from prefect import task, flow
from prefect.logging import get_run_logger

from config.editable import get_value
from database.connection import get_conn
from database.review import ml_phase_change
from ml.core import runner
from ml.features import phase
from ml.features.build import rebuild
from notifications import notify_on_completion, log_on_success, record_flow_result
from scheduled_tasks.daily_summary.location import sync_travel_phase

REBUILD_DAYS = 7


@task
def rebuild_features(since: str | None = None) -> dict:
    since = since or (datetime.now(timezone.utc) - timedelta(days=REBUILD_DAYS)).date().isoformat()
    conn = get_conn()
    try:
        return rebuild(conn, since)
    finally:
        conn.close()


@task
def mark_phases() -> dict:
    """The trip phase rule over every day, then its review cards."""
    if get_value("LOC_PHASE_MODE", "shadow") == "off":
        return {"mode": "off"}
    conn = get_conn()
    try:
        out = phase.write(conn)
        out["summary_days"] = sync_travel_phase(conn)
        conn.commit()
        out["cards"] = ml_phase_change.raise_cards(conn)
        return out
    finally:
        conn.close()


@flow(name="ML Location Daily", on_failure=[notify_on_completion], on_crashed=[notify_on_completion], on_completion=[log_on_success])
def ml_location_daily_flow(since: str | None = None):
    logger = get_run_logger()
    features = rebuild_features(since)
    logger.info("Feature layer rebuilt: %s", features)
    phases = mark_phases()
    logger.info("Trip phases: %s", phases)
    result = {"features": features, "phases": phases, "models": runner.run_daily()}
    record_flow_result(result)
    return result
