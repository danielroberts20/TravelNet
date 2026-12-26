"""
database/health/sleep/labels.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The owner's answers about short sleep nights, and what they do to the daily summary.

A night is keyed by the local date it ends on (the daily_summary date). The answers are ``ml_labels`` rows of kind
``low_sleep``, written by the review queue (database/review/low_sleep.py) and readable through the
``sleep_night_labels`` view. A night answered ``watch_died`` or ``watch_off`` was only partly recorded, so its sleep
figures are unknown, not low: the daily summary keeps the bedtime and leaves the rest empty. ``health_sleep`` itself
is never changed.
"""

KIND = "low_sleep"
INCOMPLETE = ("watch_died", "watch_off")


def is_incomplete(conn, night: str) -> bool:
    """True when the owner said the watch did not record the whole of this night."""
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'ml_labels'").fetchone():
        return False
    row = conn.execute("SELECT value FROM ml_labels WHERE kind = ? AND ref_key = ? AND superseded_by IS NULL "
                       "ORDER BY id DESC LIMIT 1", (KIND, night)).fetchone()
    return bool(row) and row[0] in INCOMPLETE


def refresh_summary(conn, night: str) -> None:
    """Recompute only the sleep columns of one daily_summary row, after an answer or its Undo. Other columns are left
    as they are, and so is the whole row when the night's raw sleep records are no longer there. Does not commit."""
    from scheduled_tasks.daily_summary.health import _sleep, _sleep_midpoint

    row = conn.execute("SELECT date, timezone, utc_start, utc_end FROM daily_summary WHERE date = ?", (night,)).fetchone()
    if not row or not row["utc_start"] or not row["timezone"]:
        return          # not summarised yet: the daily summary applies the answer when it gets there
    ctx = dict(row)
    data = {**_sleep(conn, ctx), **_sleep_midpoint(conn, ctx)}
    if data["sleep_time_local"] is None:
        return
    sets = ", ".join(f"{column} = ?" for column in data)          # fixed column names from _sleep, never user input
    conn.execute(f"UPDATE daily_summary SET {sets} WHERE date = ?", (*data.values(), night))
