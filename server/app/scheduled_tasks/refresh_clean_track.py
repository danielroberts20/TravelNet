"""
Refresh clean track: cleans the last 12 hours of GPS again, so the Location map and journal day map show today's track
without drift and spikes. Then it fills in the stored distances and map lines the Dashboard reads
(database/location/hours/). The nightly Identify Location Noise flow still redoes the last days in full.
Runs from the worker's ticker (ticker.py), not Prefect: every 10 minutes from :03 (clear of the health monitor's
quarter-hour ticks). A manual-only Prefect deployment runs it on demand. LOC_GPS_CLEAN_MODE = off stops the cleaning,
not the filling.
"""
from __future__ import annotations

from prefect import flow, get_run_logger
from config.editable import load_overrides

load_overrides()

from notifications import log_on_success, notify_on_completion, record_flow_result
from scheduled_tasks.job_logging import logger_or_fallback


def run_refresh_clean_track() -> dict:
    """The job. Runs from the ticker every 10 minutes (not Prefect); the flow below runs it on demand."""
    log = logger_or_fallback(get_run_logger, __name__)
    from database.location.hours.build import fill
    from ml.location.gps_clean.data import refresh
    result = {**refresh(), "stored": fill()}
    log.info("Clean track refresh: %s", result)
    return result


@flow(name="Refresh Clean Track", on_failure=[notify_on_completion], on_crashed=[notify_on_completion],
      on_completion=[log_on_success])
def refresh_clean_track_flow() -> dict:
    result = run_refresh_clean_track()
    record_flow_result(result)
    return result


if __name__ == "__main__":
    refresh_clean_track_flow()
