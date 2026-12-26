"""
ml/features/common.py
~~~~~~~~~~~~~~~~~~~~~
What stops, hours and days share: GPS fixes, when a silence still counts as covered, local days and known places.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

from config import general
from scheduled_tasks.daily_summary.base import get_date_context
from util import haversine_m

FEATURE_VERSION = 3       # bump when a rule or a column changes, then backfill
SAMPLE_GAP_SECS = 300     # fixes this close together are ordinary sampling, moving or not
BASE_RADIUS_M = 500       # two bases, or a fix and its base, this close are the same place
NIGHT_END_HOUR = 6        # the night that decides the base is 00:00 to 06:00 local
EVENING_HOUR = 18         # when no spot holds the night, the evening (18:00 to midnight) decides


def epoch(ts: str) -> float:
    dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    return (dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)).timestamp()


def iso(t: float) -> str:
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def shift(day: str, days: int) -> str:
    return (date.fromisoformat(day) + timedelta(days=days)).isoformat()


def dist(a: dict, b: dict) -> float:
    return haversine_m(a["latitude"], a["longitude"], b["latitude"], b["longitude"])


def load_fixes(conn, start_ts: str, end_ts: str) -> list[dict]:
    """Cleaned Overland fixes in [start_ts, end_ts), oldest first. Never the smoothed track."""
    rows = conn.execute("""
        SELECT timestamp, latitude, longitude, motion FROM location_overland_cleaned
        WHERE timestamp >= ? AND timestamp < ? ORDER BY timestamp, id
    """, (start_ts, end_ts)).fetchall()
    return [{"timestamp": r[0], "t": epoch(r[0]), "latitude": r[1], "longitude": r[2], "motion": r[3]} for r in rows]


def covered(a: dict, b: dict) -> bool:
    """Whether the time between two fixes is accounted for. Overland falls silent when the phone is still, so a
    silence that ends where it began counts; one that ends somewhere else is a gap."""
    gap = b["t"] - a["t"]
    return gap <= SAMPLE_GAP_SECS or (gap <= general.LOC_GAP_COVERED_HOURS * 3600
                                      and dist(a, b) <= general.LOC_STAY_RADIUS_M)


class Days:
    """Local days, from the daily summary's time zone rule. A day runs from its local midnight to the next one's, so
    every UTC instant belongs to exactly one day, also when the time zone changes."""

    def __init__(self, conn):
        self.conn = conn
        self._ctx: dict[str, dict] = {}

    def ctx(self, day: str) -> dict:
        if day not in self._ctx:
            self._ctx[day] = get_date_context(self.conn, day)
        return self._ctx[day]

    def start(self, day: str) -> float:
        return epoch(self.ctx(day)["utc_start"])

    def bounds(self, day: str) -> tuple[float, float]:
        """[start, end) of the day in epoch seconds. Empty when a date line crossing leaves it no time."""
        start = self.start(day)
        return start, max(start, min(self.start(shift(day, 1)), self.start(shift(day, 2))))

    def date_of(self, t: float) -> str:
        utc_day = iso(t)[:10]
        for offset in (2, 1, 0, -1):
            day = shift(utc_day, offset)
            if self.start(day) <= t:
                return day
        return shift(utc_day, -2)


class Places:
    """Known places, following merges to the surviving place."""

    def __init__(self, conn):
        rows = conn.execute(
            "SELECT id, latitude, longitude, radius_m, deleted_at, merged_into FROM known_places").fetchall()
        self.rows = {r[0]: {"id": r[0], "latitude": r[1], "longitude": r[2], "radius_m": r[3], "deleted_at": r[4],
                            "merged_into": r[5]} for r in rows}

    def surviving(self, place_id: int | None) -> int | None:
        seen = set()
        while place_id in self.rows and place_id not in seen:
            seen.add(place_id)
            place = self.rows[place_id]
            if place["merged_into"] is None:
                return None if place["deleted_at"] else place_id
            place_id = place["merged_into"]
        return None

    def pinned(self, point: dict) -> int | None:
        """The closest live place pinned on the spot itself (within a stop's radius). It names the spot even where
        a visit, with its wider radius, was recorded at a neighbour."""
        best, best_d = None, general.LOC_STAY_RADIUS_M
        for place in self.rows.values():
            if not place["deleted_at"]:
                d = dist(place, point)
                if d <= best_d:
                    best, best_d = place["id"], d
        return best

    def nearest(self, point: dict) -> int | None:
        """The closest live place whose radius covers the point."""
        best, best_d = None, None
        for place in self.rows.values():
            if place["deleted_at"]:
                continue
            d = dist(place, point)
            if d <= (place["radius_m"] or general.LOCATION_CHANGE_RADIUS_M) and (best_d is None or d < best_d):
                best, best_d = place["id"], d
        return best


def load_visits(conn, places: Places) -> list[dict]:
    """Visits that still count, oldest first, each on its surviving place."""
    rows = conn.execute("""
        SELECT id, known_place_id, arrived_at, departed_at FROM place_visits
        WHERE superseded_by IS NULL ORDER BY arrived_at, id
    """).fetchall()
    out = []
    for r in rows:
        place = places.surviving(r[1])
        if place is not None:
            out.append({"id": r[0], "place_id": place, "start": epoch(r[2]),
                        "end": epoch(r[3]) if r[3] else float("inf")})
    return out
