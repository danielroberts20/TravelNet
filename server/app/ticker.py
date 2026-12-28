"""
ticker.py
~~~~~~~~~
Runs the jobs that fire every 5 to 15 minutes (Check Watchdog, Get Power Statistics, Check Compute Power, Check Device Events,
Refresh Clean Track)
without Prefect. They did about 90% of all Prefect runs, events and log rows while doing under 7 seconds of work each
(audit 2026-12-17), and they were a large part of the SQLite "database is locked" contention on the Prefect server.

The ticker is a daemon thread started by `deployments.py` before `serve()`, so it lives and dies with the Prefect
worker container (the dead-man's-switch ping in Check Watchdog still stops if the worker dies). Prefect keeps a
manual-only deployment for each job, so they can still be run from the Dashboard.

Schedules live in `config/schedules.py` (TICKER_SCHEDULES), in UTC. Each job runs at most once per scheduled minute;
a missed minute (a slow earlier job, a restart) is skipped, not replayed. Failures push a notification on the first
failure and then at most every REMINDER_HOURS; a success after a notified failure sends one recovery note.
State (last success, failing since) is kept in DATA_DIR/ticker_state.json for check-flow-freshness.
"""
from __future__ import annotations

import json
import logging
import os
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable

from cronsim import CronSim

from config.general import DATA_DIR
from config.schedules import TICKER_SCHEDULES

logger = logging.getLogger("ticker")

STATE_FILE = Path(DATA_DIR) / "ticker_state.json"
REMINDER_HOURS = 6
POLL_SECONDS = 10


def load_jobs() -> dict[str, Callable[[], object]]:
    """The job functions, imported lazily so tests and the drift script do not pay for them."""
    from scheduled_tasks.check_compute_power import run_check_compute_power
    from scheduled_tasks.check_device_events import run_check_device_events
    from scheduled_tasks.check_watchdog import run_check_watchdog
    from scheduled_tasks.poll_shelly import run_poll_shelly
    from scheduled_tasks.refresh_clean_track import run_refresh_clean_track

    jobs = {
        "check-watchdog": run_check_watchdog,
        "poll-shelly": run_poll_shelly,
        "check-compute-power": run_check_compute_power,
        "check-device-events": run_check_device_events,
        "refresh-clean-track": run_refresh_clean_track,
    }
    assert set(jobs) == set(TICKER_SCHEDULES), "ticker jobs and TICKER_SCHEDULES differ"
    return jobs


def is_due(cron: str, slot: datetime) -> bool:
    """True when `cron` fires exactly at the minute `slot` (a UTC datetime truncated to the minute)."""
    return next(CronSim(cron, slot - timedelta(seconds=1))) == slot


def _slot(now: datetime) -> datetime:
    return now.replace(second=0, microsecond=0)


# --- state ---

def read_state(path: Path = STATE_FILE) -> dict:
    try:
        return json.loads(Path(path).read_text())
    except Exception:
        return {}


def write_state(state: dict, path: Path = STATE_FILE) -> None:
    try:
        tmp = Path(str(path) + ".tmp")
        tmp.write_text(json.dumps(state))
        os.replace(tmp, path)
    except Exception:
        logger.warning("could not write ticker state")  # a convenience: freshness then sees no entry


# --- failure handling ---

def _push(title: str, body: str, time_sensitive: bool) -> None:
    from notifications import send_notification
    try:
        send_notification(title=title, body=body, time_sensitive=time_sensitive)
    except Exception:
        logger.exception("could not send notification")


def _log_to_api(message: str) -> None:
    import requests
    from notifications import FLOW_PREFIX
    try:
        requests.post("http://ingest:8000/internal/log/warning", json={"message": FLOW_PREFIX + message}, timeout=15)
    except Exception:
        logger.warning("could not post to the API log")


def record_result(state: dict, name: str, now: datetime, error: Exception | None,
                  push=_push, log_to_api=_log_to_api) -> None:
    """Update `state[name]` after a run and send the failure / reminder / recovery notifications."""
    entry = state.setdefault(name, {})
    if error is None:
        entry["last_success"] = now.isoformat()
        if entry.pop("failing_since", None) and entry.pop("notified_at", None):
            push(f"⏳ {name}", "✅ Recovered", False)
        entry.pop("notified_at", None)
        entry.pop("last_error", None)
        return
    entry["last_failure"] = now.isoformat()
    entry["last_error"] = f"{type(error).__name__}: {error}"[:300]
    entry.setdefault("failing_since", now.isoformat())
    notified = entry.get("notified_at")
    if notified is None or now - datetime.fromisoformat(notified) >= timedelta(hours=REMINDER_HOURS):
        entry["notified_at"] = now.isoformat()
        push(f"⏳ {name}", f"❌ Failed: {entry['last_error']}", True)
        log_to_api(f"Job '{name}' failed: {entry['last_error']}")


def run_job(state: dict, name: str, fn: Callable[[], object], now: datetime, **hooks) -> None:
    try:
        fn()
        error = None
    except Exception as e:  # a job must never take the ticker down
        logger.exception("job %s failed", name)
        error = e
    record_result(state, name, now, error, **hooks)
    write_state(state)


# --- the loop ---

def tick(state: dict, jobs: dict[str, Callable[[], object]], last_slot: dict[str, datetime], now: datetime) -> None:
    slot = _slot(now)
    for name, fn in jobs.items():
        if last_slot.get(name) == slot:
            continue
        if is_due(TICKER_SCHEDULES[name][0], slot):
            last_slot[name] = slot
            run_job(state, name, fn, now)


def run_forever() -> None:
    jobs = load_jobs()
    state = read_state()
    last_slot: dict[str, datetime] = {}
    logger.info("ticker started: %s", ", ".join(jobs))
    while True:
        try:
            tick(state, jobs, last_slot, datetime.now(timezone.utc))
        except Exception:
            logger.exception("ticker loop error")
        time.sleep(POLL_SECONDS)


def start_ticker() -> threading.Thread:
    t = threading.Thread(target=run_forever, name="ticker", daemon=True)
    t.start()
    return t
