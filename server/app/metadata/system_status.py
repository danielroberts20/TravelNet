"""
metadata/system_status.py
~~~~~~~~~~~~~~~~~~~~~~~~~
The "System OK?" read: every source's last-seen against its own cadence.

One registry (SOURCES) says how to read each source's last-seen time and when it
turns amber (late) and red (dead). Thresholds come from the capture policy and the
existing STALE_DAYS_* settings, so nothing is defined twice. A source that has never
reported is "unknown" and does not colour the overall state. Red is never the first
late day: every red threshold is at least twice its amber one.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable, Optional

from config.editable import get_value
from config import general
from database.connection import get_conn
from database.periods.capture import capture_policy_for

logger = logging.getLogger(__name__)

OK, AMBER, RED, UNKNOWN = "ok", "amber", "red", "unknown"
_RANK = {OK: 0, UNKNOWN: 0, AMBER: 1, RED: 2}


@dataclass(frozen=True)
class Source:
    key: str
    label: str
    last_seen: Callable[[object], Optional[str]]      # conn -> ISO timestamp or None
    thresholds: Callable[[object], tuple[float, float]]  # policy -> (amber_hours, red_hours)


def _max(sql: str) -> Callable[[object], Optional[str]]:
    def read(conn):
        row = conn.execute(sql).fetchone()
        return row[0] if row and row[0] else None
    return read


def _days(key: str, default) -> float:
    return float(get_value(key, default)) * 24


def _stale_hours(policy) -> tuple[float, float]:
    return (policy.health_stale_hours, policy.health_stale_hours * 2)


def _shortcuts(policy) -> tuple[float, float]:
    # The backfill goes quiet overnight and when the phone is still, so allow half a day before amber.
    amber = max(policy.shortcuts_interval_minutes * 12 / 60, 12.0)
    return (amber, amber * 4)


SOURCES: tuple[Source, ...] = (
    Source("overland", "Overland location", _max("SELECT MAX(timestamp) FROM location_overland"), lambda p: (6.0, 24.0)),
    Source("shortcuts_location", "Shortcuts location", _max("SELECT MAX(timestamp) FROM location_shortcuts"), _shortcuts),
    Source("health", "Health Auto Export", _max("SELECT MAX(timestamp) FROM health_quantity"), _stale_hours),
    Source("bank_api", "Bank APIs",
           _max("SELECT MAX(last_sync_at) FROM bank_accounts WHERE sandbox = 0 AND last_sync_at IS NOT NULL"),
           lambda p: (36.0, 96.0)),
    Source("fx", "FX rates", _max("SELECT MAX(date) FROM fx_rates"),
           lambda p: (_days("STALE_DAYS_FX", general.STALE_DAYS_FX), _days("STALE_DAYS_FX", general.STALE_DAYS_FX) * 2)),
    Source("watchdog", "Watchdog heartbeat", _max("SELECT MAX(received_at) FROM watchdog_heartbeat"), lambda p: (0.25, 1.0)),
)


def _parse(ts: str) -> Optional[datetime]:
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def classify(last_seen: Optional[str], amber_h: float, red_h: float, now: datetime) -> tuple[str, Optional[float]]:
    """(state, age in hours). A source that never reported, or has an unreadable time, is unknown."""
    dt = _parse(last_seen) if last_seen else None
    if dt is None:
        return UNKNOWN, None
    age = (now - dt).total_seconds() / 3600
    if age >= red_h:
        return RED, round(age, 1)
    if age >= amber_h:
        return AMBER, round(age, 1)
    return OK, round(age, 1)


def build_status(now: Optional[datetime] = None, sources: tuple[Source, ...] = SOURCES) -> dict:
    now = now or datetime.now(timezone.utc)
    policy = capture_policy_for()
    rows = []
    with get_conn(read_only=True) as conn:
        for s in sources:
            try:
                last = s.last_seen(conn)
                amber_h, red_h = s.thresholds(policy)
                state, age = classify(last, amber_h, red_h, now)
            except Exception as e:  # one broken source must not hide the others
                logger.warning("system status: %s failed: %s", s.key, e)
                last, amber_h, red_h, state, age = None, None, None, UNKNOWN, None
            rows.append({"key": s.key, "label": s.label, "state": state, "last_seen": last,
                         "age_hours": age, "amber_after_hours": amber_h, "red_after_hours": red_h})
    worst = max((r["state"] for r in rows), key=lambda st: _RANK[st], default=OK)
    overall = worst if _RANK[worst] else OK
    return {"state": overall, "mode": policy.mode, "sources": rows,
            "as_of": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "daily_heartbeat": {"last_sent_at": _heartbeat_sent_at()}}


def _heartbeat_sent_at() -> Optional[str]:
    """When the daily heartbeat last went out (None before the first one). The Watchdog alerts if it goes missing."""
    try:
        import json
        from scheduled_tasks.daily_heartbeat import SENT_FILE
        return json.loads(SENT_FILE.read_text()).get("sent_at")
    except Exception:
        return None
