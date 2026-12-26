"""
ml/location/novelty/data.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~
Reads and writes for movement novelty. The only writer of ml_cell_days.

The squares come from cleaned GPS (never the smoothed track), without the fixes taken during a flight. Each run
recounts the last REBUILD_DAYS days, or from where the table ends; an empty table is rebuilt from the first fix.
recount_from() makes the next run start earlier, for a backfill.
"""
from __future__ import annotations

from collections import Counter

import pandas as pd

from ml.core.spec import Gate
from ml.features.common import Days, epoch, iso, load_fixes, shift
from ml.location.novelty.model import NEW, WARMUP_DAYS, cell

REBUILD_DAYS = 7
COLUMNS = ["date", "lat_i", "lon_i", "n_points"]


def _gps_range(conn) -> tuple[str | None, str | None]:
    return tuple(conn.execute("SELECT MIN(timestamp), MAX(timestamp) FROM location_overland_cleaned").fetchone())


def gate(conn) -> Gate:
    first, last = _gps_range(conn)
    if first is None:
        return Gate(False, False, "Waiting for GPS data.")
    reason = "A count of new ground, so there is nothing to train."
    if (epoch(last) - epoch(first)) < WARMUP_DAYS * 86400:
        reason += f" Tracking is under {WARMUP_DAYS} days old, so most places still read as new."
    return Gate(False, True, reason)


def load_flights(conn) -> list[tuple[float, float]]:
    return [(epoch(r[0]), epoch(r[1])) for r in conn.execute("SELECT departed_at, arrived_at FROM flights")]


def window_days(conn, days: Days, as_of) -> list[str]:
    """The local days to recount, up to yesterday."""
    first, _ = _gps_range(conn)
    if first is None:
        return []
    first_date = days.date_of(epoch(first))
    to_date = shift(days.date_of(as_of.timestamp()), -1)
    last = conn.execute("SELECT MAX(date) FROM ml_cell_days").fetchone()[0]
    day = first_date
    if last is not None:
        day = max(first_date, min(shift(to_date, 1 - REBUILD_DAYS), shift(last, 1)))
    out = []
    while day <= to_date:
        out.append(day)
        day = shift(day, 1)
    return out


def recount_from(conn, since: str) -> int:
    """Forget the squares from this local day on, so the next run counts them again. Days whose GPS has been pruned
    are kept, as is the first day that still has any: part of it may be gone. Returns the days forgotten."""
    first, _ = _gps_range(conn)
    if first is None:
        return 0
    first_date = Days(conn).date_of(epoch(first))
    pruned = conn.execute("SELECT 1 FROM ml_cell_days WHERE date < ? LIMIT 1", (first_date,)).fetchone()
    since = max(since, shift(first_date, 1) if pruned else first_date)
    days = conn.execute("SELECT COUNT(DISTINCT date) FROM ml_cell_days WHERE date >= ?", (since,)).fetchone()[0]
    conn.execute("DELETE FROM ml_cell_days WHERE date >= ?", (since,))
    return days


def day_cells(conn, days: Days, day: str, flights) -> list[tuple]:
    """(date, lat_i, lon_i, n_points) of one local day, flights left out."""
    start, end = days.bounds(day)
    counts = Counter(cell(f["latitude"], f["longitude"]) for f in load_fixes(conn, iso(start), iso(end))
                     if not any(departed <= f["t"] <= arrived for departed, arrived in flights))
    return [(day, lat_i, lon_i, n) for (lat_i, lon_i), n in sorted(counts.items())]


def build(conn, as_of) -> dict:
    days = Days(conn)
    window = window_days(conn, days, as_of)
    rows = []
    if window:
        rows = [tuple(r) for r in conn.execute(
            "SELECT date, lat_i, lon_i, n_points FROM ml_cell_days WHERE date < ? ORDER BY date, lat_i, lon_i",
            (window[0],))]
        flights = load_flights(conn)
        for day in window:
            rows.extend(day_cells(conn, days, day, flights))
    return {"cells": pd.DataFrame(rows, columns=COLUMNS), "window": pd.DataFrame({"date": window})}


def store(conn, run_id, rows) -> None:
    for row in rows:
        if "cells" not in row:
            continue
        conn.execute("DELETE FROM ml_cell_days WHERE date = ?", (row["date"],))
        conn.executemany("INSERT INTO ml_cell_days (date, lat_i, lon_i, n_points) VALUES (?, ?, ?, ?)",
                         [(row["date"], *square) for square in row["cells"]])


def actuals(conn, pending) -> dict:
    return {}


def records(conn, top: int = 3) -> dict:
    """Explorer records: squares covered in all, and the most exploratory days of each leg (an unbroken stretch in
    one country). The warm-up days are left out of the days."""
    total = conn.execute("SELECT COUNT(*) FROM (SELECT DISTINCT lat_i, lon_i FROM ml_cell_days)").fetchone()[0]
    first = conn.execute("SELECT MIN(date) FROM ml_cell_days").fetchone()[0]
    if first is None:
        return {"total_cells": 0, "warmup_until": None, "legs": []}
    warmup_until = shift(first, WARMUP_DAYS - 1)
    legs: list[dict] = []
    rows = conn.execute("""
        SELECT f.date, f.country_code, p.value
        FROM ml_day_facts f
        LEFT JOIN ml_predictions p ON p.model = 'loc_novelty' AND p.source = 'model' AND p.key = ? AND p.ts_key = f.date
        ORDER BY f.date
    """, (NEW,)).fetchall()
    for date, country, value in rows:
        if not legs or (country is not None and legs[-1]["country_code"] not in (None, country)):
            legs.append({"country_code": country, "start": date, "end": date, "days": []})
        leg = legs[-1]
        leg["country_code"] = leg["country_code"] or country
        leg["end"] = date
        if value is not None and date > warmup_until:
            leg["days"].append((date, value))
    for leg in legs:
        leg["days"] = sorted(leg["days"], key=lambda d: (-d[1], d[0]))[:top]
    return {"total_cells": total, "warmup_until": warmup_until, "legs": legs}
