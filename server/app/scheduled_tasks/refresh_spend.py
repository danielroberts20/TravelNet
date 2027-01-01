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
from database.transaction.merchant_groups import table as merchant_groups
from database.transaction.own_transfers import mark_pairs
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


def pair_own_transfers() -> list[str]:
    """Mark transfers now known to be between the owner's own accounts. Returns the summary days they fall on."""
    try:
        with get_conn() as conn:
            changed = mark_pairs(conn)
            conn.commit()
            return sorted({r[0] for ts in changed for r in conn.execute(
                "SELECT date FROM daily_summary WHERE utc_start <= ? AND utc_end > ?", (ts, ts))})
    except Exception:
        logger.warning("Could not pair own transfers; the next import will", exc_info=True)
        return []


def combine_merchants() -> None:
    """Put new rows into the merchants the owner combined."""
    try:
        merchant_groups.assign()
    except Exception:
        logger.warning("Could not update combined merchants; the next import will", exc_info=True)


def refresh(since: int | None, period_start: str | None = None, period_end: str | None = None) -> list[str]:
    """Pair own transfers, then recalculate the spend columns of the days an import touched. Returns those days."""
    paired = pair_own_transfers()
    combine_merchants()
    try:
        with get_conn(read_only=True) as conn:
            days = sorted({*days_to_refresh(conn, since, period_start, period_end), *paired})
        for day in days:
            TRANSACTIONS_DOMAIN.upsert_for_date(day)
        logger.info("Recalculated spend for %d days", len(days))
        return days
    except Exception:
        logger.warning("Could not recalculate daily spend; the monthly job will", exc_info=True)
        return []
