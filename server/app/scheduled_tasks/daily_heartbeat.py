"""
Daily heartbeat: one calm line saying whether every source is reporting. Scheduled: 08:00 UTC daily.

Reads the same "System OK?" status as the Dashboard badge (metadata/system_status.py). All good (or only unknown
sources): a quiet push, "All sources OK, last bank sync 02:10". Amber: the same quiet push naming what is late.
Red: a time-sensitive push naming what is dead. A day with no line at all is itself the signal.
"""
import json
import logging
from datetime import datetime, timezone

from prefect import flow, get_run_logger

from config.general import DATA_DIR
from metadata.system_status import AMBER, OK, RED, build_status
from notifications import log_on_success, notify_on_completion, send_notification
from scheduled_tasks.job_logging import logger_or_fallback

logger = logging.getLogger(__name__)

SENT_FILE = DATA_DIR / "daily_heartbeat.json"   # when the last heartbeat went out; the Watchdog reads it to notice a missing one


def _hhmm(ts: str | None) -> str | None:
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00")).strftime("%H:%M")
    except (AttributeError, ValueError):
        return None


def _names(rows, state) -> str:
    return ", ".join(r["label"] for r in rows if r["state"] == state)


def heartbeat_message(status: dict) -> tuple[str, str, bool]:
    """(title, body, time_sensitive) for a status read. Only red is time-sensitive."""
    rows = status["sources"]
    if status["state"] == RED:
        body = f"Not reporting: {_names(rows, RED)}."
        if any(r["state"] == AMBER for r in rows):
            body += f" Late: {_names(rows, AMBER)}."
        return "System needs attention", body, True
    if status["state"] == AMBER:
        return "System OK, one thing late", f"Late: {_names(rows, AMBER)}. Everything else is reporting.", False
    bank = next((r for r in rows if r["key"] == "bank_api" and r["state"] == OK), None)
    sync = _hhmm(bank["last_seen"]) if bank else None
    return "System OK", "All sources OK" + (f", last bank sync {sync}" if sync else "") + ".", False


def record_sent(path=None) -> None:
    """Remember when the heartbeat went out. Never raises: a missing record only means the Watchdog stays quiet."""
    try:
        (path or SENT_FILE).write_text(json.dumps({"sent_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}))
    except OSError as e:
        logger.warning("heartbeat: could not record the send time: %s", e)


@flow(name="daily-heartbeat", on_failure=[notify_on_completion], on_crashed=[notify_on_completion],
      on_completion=[log_on_success], retries=2, retry_delay_seconds=60)
def daily_heartbeat_flow():
    log = logger_or_fallback(get_run_logger, __name__)
    status = build_status()
    title, body, urgent = heartbeat_message(status)
    send_notification(title=title, body=body, time_sensitive=urgent)
    record_sent()
    log.info("heartbeat: %s (%s)", status["state"], body)
    return {"state": status["state"]}


if __name__ == "__main__":
    daily_heartbeat_flow()
