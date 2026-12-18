import json
import os
from datetime import datetime, timezone, timedelta
from pathlib import Path

from prefect import flow, get_run_logger

from config.runtime import get_app_uptime
from database.connection import get_conn
from config.general import DATA_DIR
from notifications import error_notification, notify_on_completion, ping_healthcheck
from scheduled_tasks.job_logging import logger_or_fallback

# One alert when the Watchdog goes stale, a reminder every REMINDER_HOURS while it stays down,
# and a recovery note when it returns. (The Watchdog itself alerts once and goes quiet.)
REMINDER_HOURS = 6
_STATE_FILE = DATA_DIR / "watchdog_alert_state.json"

# Plain functions, not Prefect tasks: this flow runs every 5 minutes, and each
# task run costs three state rows plus log lines. The happy path logs at DEBUG
# so successful runs ship nothing to the Prefect API log; problems still log
# at WARNING and notify.


def get_server_uptime() -> float:
    """Return seconds since TravelNet server started, read from shared volume."""
    try:
        return get_app_uptime()
    except Exception as e:
        logger_or_fallback(get_run_logger, __name__).warning(f"Could not read app start time: {e}")
        return 0.0


def get_last_heartbeat() -> dict | None:
    conn = get_conn(read_only=True)
    try:
        row = conn.execute("""
            SELECT received_at, consecutive_failures
            FROM watchdog_heartbeat
            ORDER BY received_at DESC
            LIMIT 1
        """).fetchone()
        return dict(row) if row else None
    finally:
        conn.close()


def evaluate_staleness(
    last: dict | None,
    threshold_minutes: int = 10,
    now: datetime | None = None,
) -> tuple[bool, str]:
    """Return (healthy, detail) for the most recent heartbeat row."""
    if last is None:
        return False, "no heartbeat ever received"

    now = now or datetime.now(timezone.utc)
    received_at = datetime.fromisoformat(last["received_at"].replace("Z", "+00:00"))
    age = now - received_at
    stale = age > timedelta(minutes=threshold_minutes)
    return not stale, f"last seen {int(age.total_seconds())}s ago"


def load_alert_state() -> dict:
    try:
        return json.loads(Path(_STATE_FILE).read_text())
    except Exception:
        return {}


def save_alert_state(state: dict) -> None:
    try:
        tmp = Path(str(_STATE_FILE) + ".tmp")
        tmp.write_text(json.dumps(state))
        os.replace(tmp, _STATE_FILE)
    except Exception:
        pass  # state is a convenience; a lost write at worst repeats one alert


def decide_alert(healthy: bool, state: dict, now: datetime) -> tuple[str | None, dict]:
    """Return (action, new_state); action is 'down', 'reminder', 'recovered' or None."""
    last = state.get("last_alert_at")
    if healthy:
        if last is not None:
            return "recovered", {}
        return None, state
    if last is None:
        return "down", {"last_alert_at": now.isoformat()}
    age = now - datetime.fromisoformat(last)
    if age >= timedelta(hours=REMINDER_HOURS):
        return "reminder", {"last_alert_at": now.isoformat()}
    return None, state


def run_check_watchdog() -> None:
    """The job. Runs from the ticker every 5 minutes (not Prefect); the flow below runs it on demand."""
    log = logger_or_fallback(get_run_logger, __name__)

    # Off-site dead-man's switch: this job runs every 5 min from the worker's ticker, so pings stop if TravelNet, its worker or the network dies.
    ping_healthcheck()

    uptime = get_server_uptime()
    if uptime < 600:  # less than 10 minutes — same as staleness threshold
        log.debug(f"TravelNet only up for {int(uptime)}s — skipping watchdog staleness check.")
        return

    healthy, detail = evaluate_staleness(get_last_heartbeat())
    action, new_state = decide_alert(healthy, load_alert_state(), datetime.now(timezone.utc))

    if healthy:
        log.debug(f"Watchdog ok — {detail}")
    else:
        log.warning(f"Watchdog appears to be down: {detail}")

    if action == "down":
        error_notification(f"⚠️ Watchdog is not responding — {detail}")
    elif action == "reminder":
        error_notification(f"⚠️ Watchdog is STILL not responding — {detail}")
    elif action == "recovered":
        error_notification("✅ Watchdog is responding again")

    if action:
        save_alert_state(new_state)


@flow(name="Check Watchdog", on_failure=[notify_on_completion], on_crashed=[notify_on_completion])
def check_watchdog_flow():
    run_check_watchdog()
