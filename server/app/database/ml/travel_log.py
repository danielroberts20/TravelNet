"""
database/ml/travel_log.py
~~~~~~~~~~~~~~~~~~~~~~~~~
The travel log: one local day's journeys (ml_location_segments) with their mode, times, distance and line on the map.
Read only. A journey belongs to the day it began. Correcting one goes through its review card
(database/review/ml_journey_mode.label).
"""
import json

from database.journal.manage import _downsample, _track
from database.review import ml_journey_mode as cards
from ml.features.common import Days, Places, epoch, iso

DAY_POINTS = 1500
JOURNEY_POINTS = 300


def _line(conn, lo: str, hi: str, limit: int) -> list[list[float]]:
    return [[round(lon, 5), round(lat, 5)] for lon, lat in _downsample(_track(conn, lo, hi), limit)]


def _journey(conn, days: Days, places: Places, row: dict) -> dict:
    found = json.loads(row["features_json"] or "{}")
    from_records = bool(found.get("from_flights"))
    # A flight from the records has no track of its own: its GPS was left out when the journeys were built.
    line = [] if from_records else _line(conn, row["start_ts"], iso(epoch(row["end_ts"]) + 1), JOURNEY_POINTS)
    ends = [cards.place_name(conn, places, {"longitude": p[0], "latitude": p[1]}) if p else None
            for p in ((line[0], line[-1]) if line else (None, None))]
    start, end = cards.local_time(days, row["start_ts"]), cards.local_time(days, row["end_ts"])
    modes = None
    if row["source"] == "label" and row["mode"] == "mixed":
        modes = cards.mixed_modes_of(conn, row)
    return {"start_ts": row["start_ts"], "end_ts": row["end_ts"], "mode": row["mode"], "source": row["source"],
            "modes": modes, "rule_mode": found.get("rule_mode"), "start": f"{start:%H:%M}", "end": f"{end:%H:%M}",
            "days_later": max((end.date() - start.date()).days, 0), "distance_m": row["distance_m"],
            "duration_mins": row["duration_mins"], "from": ends[0], "to": ends[1], "track": line,
            "correctable": not from_records}


def _unfinished(conn, days: Days) -> list[dict]:
    """The days still holding a journey the owner has not answered, newest first, and how many. A flight from the
    records counts as answered."""
    left: dict[str, int] = {}
    for start_ts, features in conn.execute(
            "SELECT start_ts, features_json FROM ml_location_segments WHERE source != 'label' ORDER BY start_ts DESC"):
        if not json.loads(features or "{}").get("from_flights"):
            date = days.date_of(epoch(start_ts))
            left[date] = left.get(date, 0) + 1
    return [{"date": date, "left": n} for date, n in left.items()]


def day(conn, date: str | None = None) -> dict:
    """``date`` (YYYY-MM-DD, local) or the latest day with a journey. ``previous`` and ``next`` are the nearest other
    days that have one. ``unfinished`` lists every day not yet complete. Raises ValueError for a date that does not exist."""
    days, places = Days(conn), Places(conn)
    if date is None:
        latest = conn.execute("SELECT MAX(start_ts) FROM ml_location_segments").fetchone()[0]
        if latest is None:
            return {"date": None, "previous": None, "next": None, "journeys": [], "track": [], "unfinished": []}
        date = days.date_of(epoch(latest))
    start, end = days.bounds(date)
    rows = [dict(r) for r in conn.execute(
        "SELECT * FROM ml_location_segments WHERE start_ts >= ? AND start_ts < ? ORDER BY start_ts, id",
        (iso(start), iso(end)))]
    before = conn.execute("SELECT MAX(start_ts) FROM ml_location_segments WHERE start_ts < ?", (iso(start),)).fetchone()[0]
    after = conn.execute("SELECT MIN(start_ts) FROM ml_location_segments WHERE start_ts >= ?", (iso(end),)).fetchone()[0]
    return {"date": date,
            "previous": days.date_of(epoch(before)) if before else None,
            "next": days.date_of(epoch(after)) if after else None,
            "journeys": [_journey(conn, days, places, r) for r in rows],
            "track": _line(conn, iso(start), iso(end), DAY_POINTS),
            "unfinished": _unfinished(conn, days)}
