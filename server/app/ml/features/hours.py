"""
ml/features/hours.py
~~~~~~~~~~~~~~~~~~~~
Hour facts (ml_hour_facts): for each UTC hour of a local day, how much of it the GPS accounts for and whether it was
spent at the base, at another known place or elsewhere. Under half covered is 'unknown', which is missing data and not
time away.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import datetime
from zoneinfo import ZoneInfo

from config import general
from ml.features.common import (BASE_RADIUS_M, FEATURE_VERSION, Days, covered, dist, iso)

MIN_COVERAGE = 0.5
STATES = ("base", "known", "other")


def intervals(fixes: list[dict], stops: list[dict], visits: list[dict]) -> list[dict]:
    """The accounted-for time between consecutive fixes, at the earlier fix's position, with the known place there:
    the stop's if it is inside one, else the visit's."""
    out = []
    for a, b in zip(fixes, fixes[1:]):
        if b["t"] <= a["t"] or not covered(a, b):
            continue
        stop = next((s for s in stops if s["start"] <= a["t"] <= s["end"]), None)
        place = stop["place_id"] if stop else None
        if place is None:
            place = next((v["place_id"] for v in visits if v["start"] <= a["t"] < v["end"]), None)
        out.append({"start": a["t"], "end": b["t"], "latitude": a["latitude"], "longitude": a["longitude"],
                    "place_id": place})
    return out


def clip(spans: list[dict], start: float, end: float) -> list[tuple[dict, float]]:
    """(interval, seconds of it) for those falling inside [start, end)."""
    out = []
    for s in spans:
        secs = min(end, s["end"]) - max(start, s["start"])
        if secs > 0:
            out.append((s, secs))
    return out


def rows(days: Days, day: str, spans: list[dict], base: dict | None) -> list[dict]:
    """One row per UTC hour that starts inside the local day."""
    tz = ZoneInfo(days.ctx(day)["timezone"])
    start, end = days.bounds(day)
    hour = -(-start // 3600) * 3600
    out = []
    while hour < end:
        parts = clip(spans, hour, hour + 3600)
        total = sum(secs for _, secs in parts)
        state, place, distance = "unknown", None, None
        if total >= MIN_COVERAGE * 3600:
            by_state: dict[str, float] = defaultdict(float)
            by_place: dict[int, float] = defaultdict(float)
            for span, secs in parts:
                at_base = base is not None and (dist(span, base) <= BASE_RADIUS_M or
                                                (base["place_id"] is not None and span["place_id"] == base["place_id"]))
                kind = "base" if at_base else "known" if span["place_id"] is not None else "other"
                by_state[kind] += secs
                if kind == "known":
                    by_place[span["place_id"]] += secs
            state = max(STATES, key=lambda s: by_state.get(s, 0.0))
            if state == "base":
                place = base["place_id"]
            elif state == "known":
                place = max(by_place, key=by_place.get)
            if base is not None:
                distance = round(sum(dist(s, base) * secs for s, secs in parts) / total, 1)
        out.append({"hour_utc": iso(hour), "local_date": day,
                    "local_hour": datetime.fromtimestamp(hour, tz).hour, "tz": tz.key, "state": state,
                    "known_place_id": place, "distance_m": distance,
                    "coverage": round(min(total / 3600, 1.0), 3), "feature_version": FEATURE_VERSION})
        hour += 3600
    return out
