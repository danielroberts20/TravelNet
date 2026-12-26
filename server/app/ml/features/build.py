"""
ml/features/build.py
~~~~~~~~~~~~~~~~~~~~
rebuild(conn, from_date, to_date): the feature layer of the location models (ml_stay_points, ml_hour_facts,
ml_day_facts). Idempotent: the same data gives the same rows. Reads a day at a time and commits a day at a time, so the
ingest API is never blocked for long.
"""
from __future__ import annotations

from datetime import datetime, timezone

from ml.features import days as day_facts
from ml.features import hours as hour_facts
from ml.features import stay_points
from ml.features.common import Days, Places, epoch, iso, load_fixes, load_visits, shift

MARGIN_SECS = 86400       # fixes read either side of a day, so a silence across midnight is seen whole


def _insert(conn, table: str, row: dict) -> None:
    conn.execute(f"INSERT OR REPLACE INTO {table} ({', '.join(row)}) VALUES ({', '.join(':' + c for c in row)})", row)


def _previous(conn, day: str) -> dict | None:
    cur = conn.execute("SELECT * FROM ml_day_facts WHERE date = ?", (shift(day, -1),))
    found = cur.fetchone()
    return dict(zip((c[0] for c in cur.description), found)) if found else None


def _stops(conn, start: float, end: float) -> list[dict]:
    rows = conn.execute("SELECT start_ts, end_ts, known_place_id FROM ml_stay_points "
                        "WHERE start_ts < ? AND end_ts >= ? ORDER BY start_ts", (iso(end), iso(start))).fetchall()
    return [{"start": epoch(r[0]), "end": epoch(r[1]), "place_id": r[2]} for r in rows]


def rebuild(conn, from_date: str | None = None, to_date: str | None = None, *, now: datetime | None = None) -> dict:
    """Rebuild the local days [from_date, to_date]. Defaults: from the first GPS fix to yesterday. Where the day before
    from_date has never been built, the rebuild starts at the first fix, so the base is carried correctly."""
    days = Days(conn)
    first = conn.execute("SELECT MIN(timestamp) FROM location_overland_cleaned").fetchone()[0]
    if first is None:
        return {"days": 0, "stops": 0}
    first_date = days.date_of(epoch(first))
    to_date = to_date or shift(days.date_of((now or datetime.now(timezone.utc)).timestamp()), -1)
    from_date = max(from_date or first_date, first_date)
    if from_date > first_date and _previous(conn, from_date) is None:
        from_date = first_date
    if from_date > to_date:
        return {"days": 0, "stops": 0}

    places = Places(conn)
    visits = load_visits(conn, places)
    n_stops = stay_points.rebuild(conn, days, places, visits, from_date, to_date)

    day, n_days = from_date, 0
    while day <= to_date:
        start, end = days.bounds(day)
        previous = _previous(conn, day)
        fixes = load_fixes(conn, iso(start - MARGIN_SECS), iso(end + MARGIN_SECS))
        stops = _stops(conn, start - MARGIN_SECS, end + MARGIN_SECS)
        near = [v for v in visits if v["start"] < end + MARGIN_SECS and v["end"] > start - MARGIN_SECS]
        spans = hour_facts.intervals(fixes, stops, near)
        before = None
        if previous and previous["base_lat"] is not None:
            before = {"latitude": previous["base_lat"], "longitude": previous["base_lon"],
                      "place_id": places.surviving(previous["base_place_id"])}
        base, carried = day_facts.base_for(days, day, spans, places, before)
        hours = hour_facts.rows(days, day, spans, base)
        record = day_facts.row(conn, days, day, fixes=fixes, stops=stops, visits=visits, spans=spans, hours=hours,
                               base=base, carried=carried, previous_row=previous)
        # The phase rule runs over every day after a rebuild. Until then a rebuilt day keeps the phase it had.
        stored = conn.execute("SELECT phase FROM ml_day_facts WHERE date = ?", (day,)).fetchone()
        record["phase"] = stored[0] if stored else None
        conn.execute("DELETE FROM ml_hour_facts WHERE local_date = ?", (day,))
        for hour in hours:
            _insert(conn, "ml_hour_facts", hour)
        _insert(conn, "ml_day_facts", record)
        conn.commit()
        day, n_days = shift(day, 1), n_days + 1
    return {"days": n_days, "stops": n_stops, "from": from_date, "to": to_date}
