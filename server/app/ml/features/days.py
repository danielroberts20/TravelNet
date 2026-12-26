"""
ml/features/days.py
~~~~~~~~~~~~~~~~~~~
Day facts (ml_day_facts): the base of each local day and what was done from it. Only data up to the end of the day is
used, apart from the fix that ends a silence (see common.covered). `phase` is left to its own rule (phase.py).
"""
from __future__ import annotations

import json
from collections import defaultdict
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from ml.features.common import (BASE_RADIUS_M, EVENING_HOUR, FEATURE_VERSION, NIGHT_END_HOUR, SAMPLE_GAP_SECS, Days,
                                Places, dist, iso)
from ml.features.hours import clip


def _spot(spans: list[dict], start: float, end: float) -> list[tuple[dict, float]] | None:
    """The (interval, seconds) at the one spot that holds more than half of [start, end), if any."""
    clusters: list[dict] = []
    for span, secs in clip(spans, start, end):
        cluster = next((c for c in clusters if dist(c["anchor"], span) <= BASE_RADIUS_M), None)
        if cluster is None:
            cluster = {"anchor": span, "parts": []}
            clusters.append(cluster)
        cluster["parts"].append((span, secs))
    best = max(clusters, key=lambda c: sum(s for _, s in c["parts"]), default=None)
    if best is None or sum(s for _, s in best["parts"]) <= (end - start) / 2:
        return None
    return best["parts"]


def base_for(days: Days, day: str, spans: list[dict], places: Places, previous: dict | None) -> tuple[dict | None, bool]:
    """Where most of 00:00 to 06:00 local was spent, and whether it had to be carried from the day before.

    One spot must hold more than half the night. When none does, as on an overnight journey, the spot holding more than
    half of 18:00 to midnight is used, and failing that the previous base is carried. A base within BASE_RADIUS_M of the
    previous one is the previous one."""
    tz = ZoneInfo(days.ctx(day)["timezone"])
    midnight = datetime.fromisoformat(day).replace(tzinfo=tz)
    parts = _spot(spans, days.start(day), midnight.replace(hour=NIGHT_END_HOUR).timestamp())
    if parts is None:
        parts = _spot(spans, midnight.replace(hour=EVENING_HOUR).timestamp(), (midnight + timedelta(days=1)).timestamp())
    if parts is None:
        return previous, previous is not None
    weight = sum(s for _, s in parts)
    base = {"latitude": round(sum(p["latitude"] * s for p, s in parts) / weight, 6),
            "longitude": round(sum(p["longitude"] * s for p, s in parts) / weight, 6)}
    by_place: dict[int, float] = defaultdict(float)
    for span, secs in parts:
        if span["place_id"] is not None:
            by_place[span["place_id"]] += secs
    base["place_id"] = places.pinned(base) or (max(by_place, key=by_place.get) if by_place else places.nearest(base))
    if previous is not None and dist(previous, base) <= BASE_RADIUS_M:
        return {**previous, "place_id": previous["place_id"] or base["place_id"]}, False
    return base, False


def _motion(value: str | None) -> list:
    try:
        parsed = json.loads(value) if value else []
    except ValueError:
        return []
    return parsed if isinstance(parsed, list) else []


def _movement(fixes: list[dict], stops: list[dict], base: dict | None) -> dict:
    """Distances, minutes by motion label, and when the base was left and returned to, from the day's own fixes."""
    metres, walking, driving = 0.0, 0.0, 0.0
    for a, b in zip(fixes, fixes[1:]):
        # GPS wander inside one stop is not travel.
        if not any(s["start"] <= a["t"] and b["t"] <= s["end"] for s in stops):
            metres += dist(a, b)
        secs = min(b["t"] - a["t"], SAMPLE_GAP_SECS)
        labels = _motion(a["motion"])
        walking += secs if "walking" in labels else 0
        driving += secs if "driving" in labels else 0
    furthest, left, returned, outside = None, None, None, False
    if base is not None:
        for f in fixes:
            d = dist(f, base)
            furthest = d if furthest is None else max(furthest, d)
            if d > BASE_RADIUS_M:
                left, returned, outside = left or f["timestamp"], None, True
            elif outside:
                returned, outside = f["timestamp"], False
    return {"distance_km": round(metres / 1000, 3), "minutes_walking": round(walking / 60, 1),
            "minutes_driving": round(driving / 60, 1),
            "max_km_from_base": None if furthest is None else round(furthest / 1000, 3),
            "left_base_at": left, "returned_at": returned}


def _country(conn, start: str, end: str) -> str | None:
    row = conn.execute("""
        SELECT p.country_code FROM location_overland_cleaned o JOIN places p ON p.id = o.place_id
        WHERE o.timestamp >= ? AND o.timestamp < ? AND p.country_code IS NOT NULL AND p.country_code != ''
        GROUP BY p.country_code ORDER BY COUNT(*) DESC, p.country_code LIMIT 1
    """, (start, end)).fetchone()
    return row[0] if row else None


def _in_transit(conn, start: str, end: str) -> bool:
    """A flight in the air or a change of country during the day."""
    if conn.execute("SELECT 1 FROM flights WHERE departed_at < ? AND arrived_at >= ? LIMIT 1",
                    (end, start)).fetchone():
        return True
    rows = conn.execute("SELECT country_code, entered_at FROM country_transitions WHERE entered_at < ? "
                        "ORDER BY entered_at", (end,)).fetchall()
    return any(b[1] >= start and a[0] != b[0] for a, b in zip(rows, rows[1:]))


def _first_time(conn, visits: list[dict], place_ids: set[int], start: float) -> int:
    """How many of the places had never been stopped at or visited before the day began."""
    before = {v["place_id"] for v in visits if v["start"] < start}
    before |= {r[0] for r in conn.execute(
        "SELECT DISTINCT known_place_id FROM ml_stay_points WHERE start_ts < ?", (iso(start),))}
    return len(place_ids - before)


def row(conn, days: Days, day: str, *, fixes: list[dict], stops: list[dict], visits: list[dict], spans: list[dict],
        hours: list[dict], base: dict | None, carried: bool, previous_row: dict | None) -> dict:
    start, end = days.bounds(day)
    today = [f for f in fixes if start <= f["t"] < end]
    place_ids = {s["place_id"] for s in stops
                 if s["place_id"] is not None and s["start"] < end and s["end"] >= start}
    nights = None
    if base is not None:
        same = previous_row is not None and previous_row["base_lat"] is not None and dist(
            base, {"latitude": previous_row["base_lat"], "longitude": previous_row["base_lon"]}) <= BASE_RADIUS_M
        nights = previous_row["nights_at_base"] + 1 if same else 1
    covered_secs = sum(secs for _, secs in clip(spans, start, end))
    country = _country(conn, iso(start), iso(end)) or (previous_row or {}).get("country_code")
    return {"date": day,
            "base_place_id": base["place_id"] if base else None,
            "base_lat": base["latitude"] if base else None,
            "base_lon": base["longitude"] if base else None,
            "base_carried": int(carried), "nights_at_base": nights,
            "hours_base": sum(h["state"] == "base" for h in hours),
            "hours_known": sum(h["state"] == "known" for h in hours),
            "hours_other": sum(h["state"] == "other" for h in hours),
            "places_visited": len(place_ids),
            "first_time_places": _first_time(conn, visits, place_ids, start),
            **_movement(today, stops, base),
            "country_code": country, "period_id": days.ctx(day)["period_id"],
            "was_in_transit": int(_in_transit(conn, iso(start), iso(end))), "phase": None,
            "coverage_pct": round(covered_secs / (end - start) * 100, 1) if end > start else 0.0,
            "feature_version": FEATURE_VERSION}
