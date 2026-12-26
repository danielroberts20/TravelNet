"""
Stops at a place: the stretches of 10 minutes or more spent in one spot during finished visits, for the Places map.

Working them out means reading every GPS point of every visit (several seconds for a busy place), so each visit's
answer is kept in memory. It is redone if the visit's times change, and after a restart.
"""
from config import general
from database.location.sub_places.attribution import usable_points
from database.review.sub_place_scan import still_stretches

_cache: dict[tuple, list[dict]] = {}   # (visit id, arrived, departed, accuracy limit) -> its stops


def place_stops(conn, place_id: int) -> list[dict]:
    """Every stop on every finished visit to a place, oldest visit first."""
    accuracy = general.SUB_PLACE_MAX_ACCURACY_M
    out = []
    for v in conn.execute("SELECT id, arrived_at, departed_at FROM place_visits_cleaned WHERE known_place_id = ? "
                          "AND departed_at IS NOT NULL ORDER BY arrived_at", (place_id,)).fetchall():
        key = (v["id"], v["arrived_at"], v["departed_at"], accuracy)
        if key not in _cache:
            points = [dict(p) for p in conn.execute(
                "SELECT timestamp, latitude, longitude, accuracy FROM location_unified_clean "
                "WHERE timestamp BETWEEN ? AND ? ORDER BY timestamp", (v["arrived_at"], v["departed_at"]))]
            _cache[key] = [{"latitude": round(s["latitude"], 6), "longitude": round(s["longitude"], 6),
                            "from": s["from"], "minutes": round(s["minutes"])}
                           for s in still_stretches(usable_points(points, accuracy))]
        out.extend(_cache[key])
    return out
