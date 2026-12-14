"""
database/journal/coverage.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Which days count as "journalled" for the purpose of reminders.

This is deliberately stricter than daily_summary.journal_written (which counts
any entry that covers a day, however late): a reminder should not be silenced
because you wrote something vague about a day long gone.

A day counts when an entry covers it and it is one of:
  - a contemporaneous entry,
  - a multi-day entry (the weekly catch-up exists precisely to clear a backlog), or
  - a single-day retro entry written within `retro_count_days` of that day.
Unconfirmed `drafted_from_telemetry` entries never count.

The retro limit and the unit of "a day" come from the day's period (database/journal/rules.py): in a weekly
period one counted day covers its whole Monday-Sunday week. `retro_count_days` is the default for periods
that set no limit of their own, and for days outside every period.
"""

from datetime import date, timedelta
from typing import Optional

from database.journal.rules import rule_for
from database.periods.accessor import Period, list_periods


def counted_days(conn, since: date, until: date, retro_count_days: int,
                 periods: Optional[list[Period]] = None) -> set[date]:
    periods = list_periods(conn) if periods is None else periods
    rows = conn.execute("""
        SELECT provenance, local_date, covers_start, covers_end FROM journal_entries
        WHERE provenance IN ('contemporaneous', 'retro')
          AND COALESCE(covers_end, local_date) >= ? AND COALESCE(covers_start, local_date) <= ?
    """, (since.isoformat(), until.isoformat())).fetchall()

    days: set[date] = set()
    for r in rows:
        start = date.fromisoformat(r["covers_start"] or r["local_date"])
        end = date.fromisoformat(r["covers_end"] or r["local_date"])
        written = date.fromisoformat(r["local_date"])
        multi = end > start
        d = max(start, since)
        while d <= min(end, until):
            if r["provenance"] == "contemporaneous" or multi or (written - d).days <= rule_for(periods, d, retro_count_days).retro_days:
                days.add(d)
            d += timedelta(days=1)
    return _spread_weeks(days, since, until, periods, retro_count_days)


def _spread_weeks(days: set[date], since: date, until: date, periods: list[Period], default_retro: int) -> set[date]:
    """In a weekly period an entry counts for its whole Monday-Sunday week (inside the period and the range)."""
    out = set(days)
    for d in days:
        if rule_for(periods, d, default_retro).cadence != "weekly":
            continue
        monday = d - timedelta(days=d.weekday())
        for i in range(7):
            w = monday + timedelta(days=i)
            if since <= w <= until and rule_for(periods, w, default_retro).cadence == "weekly":
                out.add(w)
    return out


def missed_streak(conn, today: date, retro_count_days: int, cap: int = 120) -> int:
    """Consecutive uncovered days ending yesterday (today is not yet over, so is excluded)."""
    yesterday = today - timedelta(days=1)
    periods = list_periods(conn)
    covered = counted_days(conn, yesterday - timedelta(days=cap), yesterday, retro_count_days, periods)
    streak, d = 0, yesterday
    # only daily-period days can be missed: a weekly or off day ends the streak
    while streak < cap and d not in covered and rule_for(periods, d, retro_count_days).cadence == "daily":
        streak += 1
        d -= timedelta(days=1)
    return streak


def cadence_for(conn, day: date, default_retro: int = 0) -> str:
    """'daily', 'weekly' or 'off' for the period `day` falls in."""
    return rule_for(list_periods(conn), day, default_retro).cadence


def covered_today(conn, today: date, retro_count_days: int) -> bool:
    return today in counted_days(conn, today, today, retro_count_days)


def entry_saved_since(conn, created_at_utc: str) -> bool:
    """Any real (non-draft) entry stored at or after the given UTC timestamp."""
    return conn.execute(
        "SELECT 1 FROM journal_entries WHERE provenance != 'drafted_from_telemetry' AND created_at >= ? LIMIT 1",
        (created_at_utc,),
    ).fetchone() is not None
