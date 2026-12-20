"""
Compute PC power check.
Runs from the worker's ticker (ticker.py), not Prefect: every 15 minutes at :07, :22, :37 and :52 (clear of the health monitor's quarter-hour ticks).

The power guard on the PC reports every 10 minutes (POST /compute/heartbeat), and pushes that depend on a heartbeat
arriving are sent from that route. This flow covers what needs no heartbeat: the guard going silent while the PC is
reachable, and "shuts down soon" / "past its deadline" from the last report. Each push is sent at most once
(compute/power.py, compute_power.notified_json).
"""

from __future__ import annotations

import socket
from datetime import datetime, timezone

from prefect import flow, get_run_logger
from config.editable import load_overrides

load_overrides()

from config.general import COMPUTE_GUARD_SILENT_MINUTES
from config.settings import settings
from compute import power
from database.connection import get_conn
from notifications import log_on_success, notify_on_completion, record_flow_result, send_notification
from scheduled_tasks.job_logging import logger_or_fallback


def pc_reachable(timeout: float = 3.0) -> bool:
    """True when either SSH port on the PC accepts a connection (WSL's or Windows')."""
    for port in (settings.compute_port, settings.compute_windows_port):
        try:
            with socket.create_connection((settings.compute_host, int(port)), timeout=timeout):
                return True
        except OSError:
            continue
    return False


def run_check(conn, now: datetime, reachable: bool, silent_minutes: float) -> dict:
    row = power.latest(conn)
    if not row:
        return {"row": None, "pushed": 0, "reachable": reachable}
    pushes, notified = power.plan_notifications(row, now, pc_reachable=reachable, silent_minutes=silent_minutes)
    power.save_notified(conn, row["id"], notified)
    for title, text in pushes:
        send_notification(title=title, body=text)
    return {"row": row["id"], "pushed": len(pushes), "reachable": reachable}


def run_check_compute_power() -> dict:
    """The job. Runs from the ticker every 15 minutes (not Prefect); the flow below runs it on demand."""
    log = logger_or_fallback(get_run_logger, __name__)
    reachable = pc_reachable()
    with get_conn() as conn:
        result = run_check(conn, datetime.now(timezone.utc), reachable, float(COMPUTE_GUARD_SILENT_MINUTES))
    log.info("Compute power check: %s", result)
    return result


@flow(name="Check Compute Power", on_failure=[notify_on_completion], on_crashed=[notify_on_completion],
      on_completion=[log_on_success])
def check_compute_power_flow() -> dict:
    result = run_check_compute_power()
    record_flow_result(result)
    return result


if __name__ == "__main__":
    check_compute_power_flow()
