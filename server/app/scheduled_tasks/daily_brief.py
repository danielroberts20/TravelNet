"""
Daily brief for the Overview page. Scheduled: 08:20 daily, in the owner's current timezone like every schedule, after the 08:00 daily summary it reads.

TravelNet assembles a small block of FACTS (yesterday against the 14 days before it, the "System OK?" read, what needs
the owner) and sends it to Trevor, which narrates it. Trevor only narrates: it has no tools and no database for this
call, and it checks that every number it writes is in the facts. The flow stops early, spending nothing, when the
master switch or the brief toggle is off; Trevor also checks, and pauses itself at the monthly cap.
"""
import logging
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import httpx
from prefect import flow, get_run_logger

from config.settings import settings
from database.connection import get_conn
from metadata.system_status import build_status
from notifications import log_on_success, notify_on_completion
from scheduled_tasks.job_logging import logger_or_fallback
from scheduled_tasks.trevor_client import feature_on

logger = logging.getLogger(__name__)

DAY_KEYS = ("steps", "sleep_hours", "distance_km", "spend_gbp", "resting_hr")
TEXT_KEYS = ("city", "country")


def _avg(conn, key: str, day: str) -> float | None:
    r = conn.execute(f"SELECT AVG({key}) FROM daily_summary WHERE date < ? AND date >= date(?, '-14 days') AND {key} IS NOT NULL",
                     (day, day)).fetchone()
    return round(r[0], 1) if r and r[0] is not None else None


def build_facts(conn, day: str, status: dict) -> dict:
    row = conn.execute("SELECT * FROM daily_summary WHERE date = ?", (day,)).fetchone()
    cols = row.keys() if row is not None else []
    today = {k: row[k] for k in DAY_KEYS + TEXT_KEYS if k in cols and row[k] is not None} if row is not None else {}
    if row is not None and "is_anomaly" in cols and row["is_anomaly"]:
        today["is_anomaly"] = True
    vs = {k: v for k in DAY_KEYS if k in today for v in [_avg(conn, k, day)] if v is not None}
    late = [r["label"] for r in status["sources"] if r["state"] in ("amber", "red")]
    return {
        "date": day,
        "day_available": row is not None,
        "day": today,
        "vs_14d_avg": vs,
        "system": {"state": status["state"], "late_sources": late},
        "needs_you": {
            "open_health_gaps": conn.execute("SELECT COUNT(*) FROM health_gap_events WHERE status='open'").fetchone()[0],
            "open_review_items": conn.execute("SELECT COUNT(*) FROM review_queue WHERE status='open'").fetchone()[0],
        },
    }


def post_brief(day: str, facts: dict, post=httpx.post) -> dict:
    r = post(f"{settings.trevor_url}/insights/brief", json={"date": day, "facts": facts},
             headers={"x-api-key": settings.trevor_api_key}, timeout=180)
    r.raise_for_status()
    return r.json()


def local_yesterday(conn, now: datetime) -> str:
    """Yesterday's date where the owner is. Schedules fire in the owner's current timezone, and daily_summary dates are local
    days, so 'now minus one day' in UTC is a day too early for anywhere ahead of UTC (it briefed the same day twice)."""
    tz = "UTC"
    try:
        row = conn.execute("SELECT to_tz FROM transition_timezone ORDER BY transitioned_at DESC LIMIT 1").fetchone()
        if row and row[0]:
            tz = row[0]
        ZoneInfo(tz)
    except Exception:
        tz = "UTC"
    return (now.astimezone(ZoneInfo(tz)) - timedelta(days=1)).strftime("%Y-%m-%d")


def run_daily_brief(now: datetime | None = None, post=httpx.post) -> dict:
    if not feature_on("brief"):
        return {"status": "skipped", "reason": "the master switch or the brief toggle is off"}
    now = now or datetime.now(timezone.utc)
    with get_conn(read_only=True) as conn:
        day = local_yesterday(conn, now)
        facts = build_facts(conn, day, build_status())
    out = post_brief(day, facts, post)
    return {"status": out.get("status"), "reason": out.get("reason"), "date": day}


@flow(name="Daily Brief", on_failure=[notify_on_completion], on_crashed=[notify_on_completion],
      on_completion=[log_on_success], retries=1, retry_delay_seconds=300)
def daily_brief_flow():
    result = run_daily_brief()
    logger_or_fallback(get_run_logger, __name__).info("daily brief: %s", result)
    return result


if __name__ == "__main__":
    daily_brief_flow()
