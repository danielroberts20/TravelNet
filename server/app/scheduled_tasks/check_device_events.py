"""
Device events checks: the phone's heartbeat and the "likely dead watch" flag.
Runs from the worker's ticker (ticker.py), not Prefect: every 15 minutes at :11, :26, :41 and :56 (clear of the health
monitor's quarter-hour ticks and the compute power check). A manual-only Prefect deployment runs it on demand.

Each run:
  1. Recomputes the dead-watch verdict for every watch (device_events/derive.py), stores it in derived_watch_status, and
     pushes once when a watch becomes "likely dead" (and once when it recovers, if the first push was sent).
  2. Checks every phone that has sent a heartbeat: silent for DEVICE_HEARTBEAT_MISSING_HOURS pushes an alert (the iOS
     "silently stopped" failure), repeats every DEVICE_ALERT_REMINDER_HOURS, and ends with a recovery note. A device
     whose token was revoked is retired and never alerts.

Nothing happens until a device has uploaded: no heartbeat ever received means no alert.
"""
from __future__ import annotations

from datetime import datetime, timezone

from prefect import flow, get_run_logger
from config.editable import load_overrides

load_overrides()

from database.connection import get_conn
from device_events import derive
from notifications import log_on_success, notify_on_completion, record_flow_result, send_notification, warning_notification
from scheduled_tasks.job_logging import logger_or_fallback


def run_check(conn, now: datetime, push_warning=warning_notification, push=send_notification) -> dict:
    """The whole check on `conn` (the caller commits). Returns counts for the run log."""
    verdicts = derive.evaluate_watches(conn, now)
    changes = derive.record_watch_verdicts(conn, verdicts, now)
    for verdict, kind in changes:
        if kind == "dead":
            push_warning(derive.watch_message(verdict, now))
        else:
            push_warning("Apple Watch is reporting again.")
    alerts = derive.check_phone_heartbeats(conn, now)
    for _device, action, text in alerts:
        if action == "recovered":
            push(title="📱 Phone heartbeat", body=text, time_sensitive=False)
        else:
            push(title="📵 Phone heartbeat missing", body=text, time_sensitive=True)
    return {"watches": len(verdicts), "likely_dead": sum(v.likely_dead for v in verdicts),
            "watch_pushes": len(changes), "heartbeat_pushes": len(alerts)}


def run_check_device_events() -> dict:
    """The job. Runs from the ticker every 15 minutes (not Prefect); the flow below runs it on demand."""
    log = logger_or_fallback(get_run_logger, __name__)
    with get_conn() as conn:
        result = run_check(conn, datetime.now(timezone.utc))
    log.info("Device events check: %s", result)
    return result


@flow(name="Check Device Events", on_failure=[notify_on_completion], on_crashed=[notify_on_completion],
      on_completion=[log_on_success])
def check_device_events_flow() -> dict:
    result = run_check_device_events()
    record_flow_result(result)
    return result


if __name__ == "__main__":
    check_device_events_flow()
