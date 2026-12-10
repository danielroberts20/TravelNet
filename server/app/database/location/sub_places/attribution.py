"""
database/location/sub_places/attribution.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Infer which sub-places a visit touched from its GPS points.

For each active sub-place with coordinates, a *stretch* is a run of points
inside the sub-place's radius. Brief exits (up to SUB_PLACE_EXIT_TOLERANCE_MINS
outside) do not end a stretch. A stretch counts if it lasts at least
SUB_PLACE_MIN_DWELL_MINS. Sub-places may overlap, so one moment can count for
two of them; that is deliberate (a cafe inside a market).

``find_stretches`` is pure (tested directly). ``attribute_visit`` loads the
visit's points and writes rows (source 'auto') when SUB_PLACE_ATTRIBUTION_MODE
is 'live'; in 'shadow' it only logs what it would write. It is called when a
visit closes and by the backfill script.
"""

import logging
from datetime import datetime
from typing import Iterable

from config import general
from database.connection import get_conn
from database.location.visit_sub_places.table import VisitSubPlaceRecord, insert_with
from util import haversine_m

logger = logging.getLogger(__name__)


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
            SELECT timestamp, latitude, longitude FROM location_unified
            WHERE timestamp BETWEEN ? AND ? ORDER BY timestamp
        """, (visit["arrived_at"], visit["departed_at"])).fetchall()]

    found = []
    for sp in subs:
        for arrived, departed in find_stretches(points, sp, general.SUB_PLACE_MIN_DWELL_MINS,
                                                general.SUB_PLACE_EXIT_TOLERANCE_MINS):
            found.append({"visit_id": visit_id, "sub_place_id": sp["id"], "name": sp["name"],
                          "arrived_at": arrived, "departed_at": departed})

    if mode == "shadow":
        for f in found:
            logger.info("[shadow] sub-place attribution: visit %d -> %r %s..%s",
                        visit_id, f["name"], f["arrived_at"], f["departed_at"])
        return found

    with get_conn() as conn:
        for f in found:
            insert_with(conn, VisitSubPlaceRecord(visit_id=visit_id, sub_place_id=f["sub_place_id"],
                                                  source="auto", arrived_at=f["arrived_at"],
                                                  departed_at=f["departed_at"]))
    if found:
        logger.info("Attributed %d sub-place stretch(es) to visit %d", len(found), visit_id)
    return found
