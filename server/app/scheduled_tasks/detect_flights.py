"""
scheduled_tasks/detect_flights.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Looks for plane-speed moves in the location track and asks about them in the Review queue. Nothing is written to the
flights table here: the owner's answer does that (database/review/detected_flight.py).
"""
from config.editable import load_overrides
load_overrides()

from datetime import date, timedelta

from prefect import task, flow
from prefect.logging import get_run_logger

from database.review import detected_flight
from notifications import record_flow_result, notify_on_completion, log_on_success

LOOKBACK_DAYS = 30      # far enough for a late upload after weeks offline


@task
def ask_about_flights(since: str) -> dict:
    return detected_flight.scan(since=since)


@flow(name="Detect Flights", on_failure=[notify_on_completion], on_crashed=[notify_on_completion], on_completion=[log_on_success])
def detect_flights_flow(since: str | None = None):
    logger = get_run_logger()
    result = ask_about_flights(since or (date.today() - timedelta(days=LOOKBACK_DAYS)).isoformat())
    logger.info("detect_flights: %s", result)
    record_flow_result(result)
    return result
