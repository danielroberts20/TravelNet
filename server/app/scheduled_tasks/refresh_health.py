"""
scheduled_tasks/refresh_health.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Recalculate the health columns of every day a health upload changed, however old. Only days that already have a daily
summary are touched; a new day gets its totals when the daily summary job creates it. A failure here never fails the
upload.
"""
import logging
from datetime import date, timedelta

from database.connection import get_conn
from scheduled_tasks.daily_summary.health import HEALTH_DOMAIN

logger = logging.getLogger(__name__)

# A day that already had a total and loses this share of it is worth a look: a partial upload may have replaced more.
DROP_SHARE = 0.3
WATCHED = ("steps", "distance_km", "active_energy_kcal")


def days_to_refresh(conn, quantity: set[str], sleep: set[str]) -> list[str]:
    """Summary days whose window holds a changed row. A night also counts towards the days either side of it."""
    stamps = quantity | sleep
    if not stamps:
        return []
    first = (date.fromisoformat(min(stamps)[:10]) - timedelta(days=2)).isoformat()
    last = (date.fromisoformat(max(stamps)[:10]) + timedelta(days=2)).isoformat()
    windows = conn.execute(
        "SELECT date, utc_start, utc_end FROM daily_summary WHERE date BETWEEN ? AND ?", (first, last)
    ).fetchall()
    known = {w[0] for w in windows}
    days = set()
    for day, start, end in windows:
        if any(start <= ts < end for ts in quantity):
            days.add(day)
        if any(start <= ts < end for ts in sleep):
            d = date.fromisoformat(day)
            days.update(known & {(d + timedelta(days=n)).isoformat() for n in (-1, 0, 1)})
    return sorted(days)


def refresh(quantity: set[str], sleep: set[str]) -> list[str]:
    """Recalculate the health columns of the days an upload changed. Returns those days."""
    try:
        with get_conn(read_only=True) as conn:
            days = days_to_refresh(conn, quantity, sleep)
        for day in days:
            with get_conn(read_only=True) as conn:
                before = conn.execute(f"SELECT {', '.join(WATCHED)} FROM daily_summary WHERE date = ?", (day,)).fetchone()
            after = HEALTH_DOMAIN.upsert_for_date(day)
            dropped = [c for c in WATCHED if before[c] and (after.get(c) or 0) < before[c] * (1 - DROP_SHARE)]
            if dropped:
                logger.warning("A health upload lowered %s for %s by more than %d%%",
                               ", ".join(dropped), day, DROP_SHARE * 100)
        logger.info("Recalculated health for %d days", len(days))
        return days
    except Exception:
        logger.warning("Could not recalculate the daily health summary", exc_info=True)
        return []
