"""
scheduled_tasks/refresh_spend.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Keep the daily spend totals in step with the ledger when rows are added: take ``mark()`` before an import and give it to
``refresh()`` afterwards. Only days that already have a daily summary are touched; a new day gets its totals when the
daily summary job creates it. A failure here never fails the import that called it.
"""
import logging
from datetime import date, timedelta

from database.connection import get_conn
from scheduled_tasks.daily_summary.transactions import TRANSACTIONS_DOMAIN

logger = logging.getLogger(__name__)

PAD_DAYS = 2    # a statement's month, stored in UTC, can reach into the days either side of it


def mark() -> int | None:
    """The newest ledger row before an import."""
    try:
        with get_conn(read_only=True) as conn:
            return conn.execute("SELECT COALESCE(MAX(rowid), 0) FROM transactions").fetchone()[0]
    except Exception:
        logger.warning("Could not note the newest transaction", exc_info=True)
        return None


def days_to_refresh(conn, since: int | None, period_start: str | None = None, period_end: str | None = None) -> list[str]:
    """The summary days holding a row added after ``since``, plus those of an uploaded period (which also covers rows
    that only changed, and the days that are now complete)."""
    days = set()
    if since is not None:
        days.update(r[0] for r in conn.execute(
            "SELECT DISTINCT d.date FROM transactions t JOIN daily_summary d ON t.timestamp >= d.utc_start AND t.timestamp < d.utc_end "
            "WHERE t.rowid > ?", (since,)))
    if period_start and period_end:
        first = (date.fromisoformat(period_start) - timedelta(days=PAD_DAYS)).isoformat()
        last = (date.fromisoformat(period_end) + timedelta(days=PAD_DAYS)).isoformat()
        days.update(r[0] for r in conn.execute("SELECT date FROM daily_summary WHERE date BETWEEN ? AND ?", (first, last)))
    return sorted(days)


def refresh(since: int | None, period_start: str | None = None, period_end: str | None = None) -> list[str]:
    """Recalculate the spend columns of the days an import touched. Returns those days."""
    try:
        with get_conn(read_only=True) as conn:
            days = days_to_refresh(conn, since, period_start, period_end)
        for day in days:
            TRANSACTIONS_DOMAIN.upsert_for_date(day)
        logger.info("Recalculated spend for %d days", len(days))
        return days
    except Exception:
        logger.warning("Could not recalculate daily spend; the monthly job will", exc_info=True)
        return []
