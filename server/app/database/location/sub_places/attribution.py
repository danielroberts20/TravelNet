"""
database/location/sub_places/attribution.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Infer which sub-places a visit touched from its GPS points.

For each active sub-place with coordinates, a *stretch* is a run of points
inside the sub-place's radius. Brief exits (up to SUB_PLACE_EXIT_TOLERANCE_MINS
outside) do not end a stretch. A stretch counts if it lasts at least
SUB_PLACE_MIN_DWELL_MINS. Sub-places may overlap, so one moment can count for
two of them; that is deliberate (a cafe inside a market).

Each stay gets a confidence from 0 to 1: how likely the points are to be inside
the circle given their GPS accuracy, shared with any similar-sized sub-place
that fits the same points. Below SUB_PLACE_MIN_CONFIDENCE nothing is recorded
and the visit stays on the parent place.

``find_stretches`` and ``scored_stays`` are pure (tested directly). ``attribute_visit`` loads the
visit's points and writes rows (source 'auto') when SUB_PLACE_ATTRIBUTION_MODE
is 'live'; in 'shadow' it only logs what it would write. It is called when a
visit closes and by the backfill script.
"""

import logging
import math
from datetime import datetime
from typing import Iterable

from config import general
from database.connection import get_conn
from database.location.visit_sub_places.table import VisitSubPlaceRecord, insert_with
from util import haversine_m

logger = logging.getLogger(__name__)

AREA_RADIUS_RATIO = 2
DEFAULT_ACCURACY_M = 20   # for a point that reports none
MIN_ACCURACY_M = 5        # phones claim better than this; do not believe it


def _epoch(ts: str) -> float:
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()


def find_stretches(points: Iterable[dict], sub_place: dict,
                   min_dwell_mins: float, exit_tolerance_mins: float) -> list[tuple[str, str]]:
    """Return (arrived_at, departed_at) for each qualifying stretch at one sub-place.

    ``points`` are dicts with timestamp/latitude/longitude, oldest first.
    ``sub_place`` needs latitude, longitude and radius_m.
    """
    lat, lon, radius = sub_place["latitude"], sub_place["longitude"], sub_place["radius_m"]
    if lat is None or lon is None:
        return []
    stretches: list[tuple[str, str]] = []
    start = last_in = None
    for p in points:
        inside = haversine_m(lat, lon, p["latitude"], p["longitude"]) <= radius
        t = p["timestamp"]
        if inside:
            if start is None:
                start = t
            last_in = t
        elif last_in is not None and _epoch(t) - _epoch(last_in) > exit_tolerance_mins * 60:
            if _epoch(last_in) - _epoch(start) >= min_dwell_mins * 60:
                stretches.append((start, last_in))
            start = last_in = None
    if last_in is not None and _epoch(last_in) - _epoch(start) >= min_dwell_mins * 60:
        stretches.append((start, last_in))
    return stretches


def _inside_chance(point: dict, sub_place: dict) -> float:
    """Chance the true position is inside the circle, treating the reported accuracy as one standard deviation."""
    spread = max(point.get("accuracy") or DEFAULT_ACCURACY_M, MIN_ACCURACY_M)
    margin = sub_place["radius_m"] - haversine_m(sub_place["latitude"], sub_place["longitude"],
                                                 point["latitude"], point["longitude"])
    return 0.5 * (1 + math.erf(margin / (math.sqrt(2) * spread)))


def stay_confidence(points: list[dict], sub_place: dict, rivals: list[dict]) -> float:
    """Mean over the stay's points of being inside this circle rather than a rival's."""
    total = 0.0
    for p in points:
        mine = _inside_chance(p, sub_place)
        other = sum(_inside_chance(p, r) for r in rivals)
        total += mine * mine / (mine + other) if mine + other > 0 else 0.0
    return round(total / len(points), 2) if points else 0.0


def scored_stays(subs: list[dict], points: list[dict], min_dwell_mins: float,
                 exit_tolerance_mins: float, only: set | None = None) -> list[tuple[int, str, str, float]]:
    """Every qualifying stay as (sub_place_id, arrived_at, departed_at, confidence). ``only`` limits which sub-places
    are looked for; the rest still count as rivals."""
    out = []
    for sp in subs:
        if only is not None and sp["id"] not in only:
            continue
        # A sub-place much wider than this one is an area holding it, not a rival for the same spot.
        rivals = [o for o in subs if o["id"] != sp["id"] and o["radius_m"]
                  and max(o["radius_m"], sp["radius_m"]) < AREA_RADIUS_RATIO * min(o["radius_m"], sp["radius_m"])]
        for arrived, departed in find_stretches(points, sp, min_dwell_mins, exit_tolerance_mins):
            during = [p for p in points if arrived <= p["timestamp"] <= departed]
            out.append((sp["id"], arrived, departed, stay_confidence(during, sp, rivals)))
    return out


def usable_points(points: list[dict], max_accuracy_m: float) -> list[dict]:
    return [p for p in points if p.get("accuracy") is None or p["accuracy"] <= max_accuracy_m]


def attribute_visit(visit_id: int, mode: str | None = None) -> list[dict]:
    """Attribute sub-places to one closed visit. Returns the rows found (written only in live mode)."""
    mode = mode or general.SUB_PLACE_ATTRIBUTION_MODE
    if mode not in ("shadow", "live"):
        return []
    with get_conn(read_only=True) as conn:
        visit = conn.execute(
            "SELECT id, known_place_id, arrived_at, departed_at FROM place_visits WHERE id = ?",
            (visit_id,),
        ).fetchone()
        if visit is None or visit["departed_at"] is None:
            return []
        subs = [dict(r) for r in conn.execute("""
            SELECT id, name, latitude, longitude, radius_m FROM sub_places
            WHERE known_place_id = ? AND archived_at IS NULL AND latitude IS NOT NULL
        """, (visit["known_place_id"],)).fetchall()]
        if not subs:
            return []
        points = [dict(r) for r in conn.execute("""
            SELECT timestamp, latitude, longitude, accuracy FROM location_unified_clean
            WHERE timestamp BETWEEN ? AND ? ORDER BY timestamp
        """, (visit["arrived_at"], visit["departed_at"])).fetchall()]

    names = {sp["id"]: sp["name"] for sp in subs}
    stays = scored_stays([sp for sp in subs if sp["radius_m"]], usable_points(points, general.SUB_PLACE_MAX_ACCURACY_M),
                         general.SUB_PLACE_MIN_DWELL_MINS, general.SUB_PLACE_EXIT_TOLERANCE_MINS)
    found = [{"visit_id": visit_id, "sub_place_id": sub, "name": names[sub], "arrived_at": arrived,
              "departed_at": departed, "confidence": score}
             for sub, arrived, departed, score in stays if score >= general.SUB_PLACE_MIN_CONFIDENCE]

    if mode == "shadow":
        for f in found:
            logger.info("[shadow] sub-place attribution: visit %d -> %r %s..%s",
                        visit_id, f["name"], f["arrived_at"], f["departed_at"])
        return found

    with get_conn() as conn:
        for f in found:
            insert_with(conn, VisitSubPlaceRecord(visit_id=visit_id, sub_place_id=f["sub_place_id"],
                                                  source="auto", arrived_at=f["arrived_at"],
                                                  departed_at=f["departed_at"], confidence=f["confidence"]))
    if found:
        logger.info("Attributed %d sub-place stretch(es) to visit %d", len(found), visit_id)
    return found
