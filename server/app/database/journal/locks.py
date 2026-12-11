"""
database/journal/locks.py
~~~~~~~~~~~~~~~~~~~~~~~~~
Days the owner locked against journal changes.

A locked day cannot gain, lose or change an entry: an entry that covers it cannot be edited, re-dated or deleted, and no
new entry can cover it. Days are unlocked by default; only a day before today can be locked (a day is not over, and
the iOS quick-capture Shortcut writes to it). An entry covering several days is locked if any one of them is.

The table holds only dates (journal_day_locks), no text, so Trevor needs no deny-list entry for it. Every function
tolerates the table not existing yet (an older database): nothing is locked then.
"""

import sqlite3
from datetime import date, timedelta
from typing import Iterable, Optional


class DayLocked(Exception):
    """Raised when a change touches locked days. `days` lists them, oldest first."""

    def __init__(self, days: list[str]):
        self.days = sorted(days)
        super().__init__(message(self.days))


def message(days: list[str]) -> str:
    shown = ", ".join(days[:5]) + (f" and {len(days) - 5} more" if len(days) > 5 else "")
    if len(days) == 1:
        return f"{shown} is locked. Unlock the day to change an entry that covers it."
    return f"{shown} are locked. Unlock those days to change an entry that covers them."


def _iso_days(start: str, end: str) -> list[str]:
    s, e = date.fromisoformat(start), date.fromisoformat(end)
    return [(s + timedelta(days=i)).isoformat() for i in range((e - s).days + 1)]


def locked_days(conn) -> set[str]:
    try:
        return {r[0] for r in conn.execute("SELECT local_date FROM journal_day_locks")}
    except sqlite3.OperationalError:
        return set()


def span(row) -> tuple[str, str]:
    """(first day, last day) an entry row covers."""
    return (row["covers_start"] or row["local_date"], row["covers_end"] or row["covers_start"] or row["local_date"])


def entry_locked(row, locked: set[str]) -> bool:
    if not locked:
        return False
    start, end = span(row)
    return any(d in locked for d in _iso_days(start, end))


def check_range(conn, start: str, end: str, locked: Optional[Iterable[str]] = None) -> None:
    """Raise DayLocked if any day in [start, end] is locked."""
    locked = set(locked) if locked is not None else locked_days(conn)
    hit = [d for d in _iso_days(start, end) if d in locked]
    if hit:
        raise DayLocked(hit)


def check_entry(conn, row) -> None:
    check_range(conn, *span(row))


def set_lock(conn, day: str, locked: bool) -> None:
    if locked:
        conn.execute("INSERT OR IGNORE INTO journal_day_locks (local_date) VALUES (?)", (day,))
    else:
        conn.execute("DELETE FROM journal_day_locks WHERE local_date = ?", (day,))
