"""
scheduled_tasks/ml_location_daily.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Daily, before the daily summary: rebuild the location feature layer for the last 7 days, mark trip phases, run the location models, ask where the place clusters differ from the named
places, then ask what some places are, then rebuild the
last 3 days of journeys and ask about a few of them.
Run with `since` (YYYY-MM-DD) to backfill.
"""
from config.editable import load_overrides
load_overrides()

from datetime import datetime, timedelta, timezone

from prefect import task, flow
from prefect.logging import get_run_logger

from config.editable import get_value
from database.connection import get_conn
from database.review import ml_cluster_suggestion, ml_day_type_name, ml_journey_mode, ml_phase_change, ml_place_type, ml_stretch_purpose, ml_surprise_day
from ml.core import registry, runner
from ml.features import journeys, phase
from ml.features.build import rebuild
from ml.location.novelty.data import recount_from
from ml.location.place_types.data import weekly_grouping
from notifications import notify_on_completion, log_on_success, record_flow_result
from scheduled_tasks.daily_summary.location import sync_anomaly_score, sync_travel_phase

REBUILD_DAYS = 7
JOURNEY_DAYS = 3
AFTER_JOURNEYS = ("loc_transport",)   # they guess about journeys, so run once those are rebuilt


@task
def rebuild_features(since: str | None = None) -> dict:
    backfill = since is not None
    since = since or (datetime.now(timezone.utc) - timedelta(days=REBUILD_DAYS)).date().isoformat()
    conn = get_conn()
    try:
        out = rebuild(conn, since)
        if backfill:                       # movement novelty reads the GPS itself, so tell it to go back as far
            out["novelty_days"] = recount_from(conn, since)
            conn.commit()
        return out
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
        out["purpose_cards"] = ml_stretch_purpose.raise_cards(conn)
        return out
    finally:
        conn.close()


@task
def day_type_questions() -> dict:
    """Review cards to name the types of day the learned phase model found."""
    if get_value("LOC_PHASES_MODE", "shadow") == "off":
        return {"mode": "off"}
    conn = get_conn()
    try:
        return {"cards": ml_phase_change.raise_state_cards(conn)}
    finally:
        conn.close()


@task
def day_name_questions() -> dict:
    """Review cards to name the day types (ml/location/embeddings) that have no name."""
    if get_value("LOC_EMBEDDINGS_MODE", "shadow") == "off":
        return {"mode": "off"}
    conn = get_conn()
    try:
        return {"cards": ml_day_type_name.raise_cards(conn)}
    finally:
        conn.close()


@task
def surprising_days() -> dict:
    """What follows from the routine model's day scores: the daily summary once live, and the review cards."""
    if get_value("LOC_ROUTINE_MODE", "shadow") == "off":
        return {"mode": "off"}
    conn = get_conn()
    try:
        out = {"summary_days": sync_anomaly_score(conn)}
        conn.commit()
        out["cards"] = ml_surprise_day.raise_cards(conn)
        return out
    finally:
        conn.close()


@task
def place_suggestions() -> dict:
    """Review cards for where the place clusters disagree with the named places."""
    if get_value("LOC_PLACE_CLUSTERS_MODE", "shadow") == "off":
        return {"mode": "off"}
    conn = get_conn()
    try:
        return ml_cluster_suggestion.raise_cards(conn)
    finally:
        conn.close()


@task
def place_type_questions() -> dict:
    """The week's grouping of places, then review cards asking what some of them are."""
    if get_value("LOC_PLACE_TYPES_MODE", "shadow") == "off":
        return {"mode": "off"}
    conn = get_conn()
    try:
        grouping = weekly_grouping(conn)
        conn.commit()
        return {"grouping": grouping, "cards": ml_place_type.raise_cards(conn)}
    finally:
        conn.close()


@task
def build_journeys(since: str | None = None) -> dict:
    """Journeys (the first run covers every day), then their review cards."""
    since = since or (datetime.now(timezone.utc) - timedelta(days=JOURNEY_DAYS)).date().isoformat()
    conn = get_conn()
    try:
        out = journeys.rebuild(conn, since)
        out["models"] = runner.run_daily(list(AFTER_JOURNEYS), conn=conn)
        out["cards"] = ml_journey_mode.raise_cards(conn)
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
    models = runner.run_daily([m.name for m in registry.MODELS if m.name not in AFTER_JOURNEYS])
    logger.info("Types of day: %s", day_type_questions())
    logger.info("Day type names: %s", day_name_questions())
    surprise = surprising_days()
    logger.info("Surprising days: %s", surprise)
    places = place_suggestions()
    logger.info("Place suggestions: %s", places)
    types = place_type_questions()
    logger.info("Place types: %s", types)
    found = build_journeys(since)      # last: nothing above reads journeys, so a failure here holds nothing up
    logger.info("Journeys: %s", found)
    models = {**models, **found.pop("models", {})}
    result = {"features": features, "phases": phases, "models": models, "surprise": surprise, "places": places,
              "types": types,
              "journeys": found}
    record_flow_result(result)
    if failed := runner.failures(models):      # last, so one failing model holds nothing else up
        raise RuntimeError(f"Location models failed: {', '.join(failed)}. See ml_model_status.last_error.")
    return result
