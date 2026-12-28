"""
database/location/hours/build.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Fills location_hours and location_stay_shapes. The only writer of both (triggers only delete).

``fill`` writes whatever is missing, newest first and a limited number at a time, so it backfills history by itself.
It runs after each cleaning of the GPS track, which calls ``forget_hours`` for the hours it rewrote.

The Dashboard works out the same numbers from raw points when a row is missing (Dashboard/location_track.py). The two
must agree: change the distance, simplifying or stay rules in both places, then empty the tables.
"""
from __future__ import annotations

import json
import math
from datetime import datetime, timedelta, timezone

from database.connection import get_conn

MAX_ACCURACY_M = 100.0      # fixes less precise than this are left out of distances
MAX_SPEED_MS = 300.0        # hops faster than a jet are bad fixes
MIN_HOP_M = 10.0            # shorter hops are GPS wobble while standing still
DEDUPE_M, DEDUPE_S = 15, 30
TOLERANCE_DEG = 0.00011     # Douglas-Peucker, about 12 m
DEFAULT_PLACE_RADIUS_M = 500
STAY_MIN_RADIUS_M = 25
STAY_SPREAD_QUANTILE = 0.8
HOURS_PER_RUN = 300
STAYS_PER_RUN = 60
HOURS_PER_COMMIT = 24       # short write locks: other jobs share the database

# What the map draws: every unflagged Overland fix, plus the Shortcuts points with no Overland fix within 3 minutes.
POINTS_SQL = """
    SELECT o.timestamp, o.latitude, o.longitude, o.horizontal_accuracy, c.latitude, c.longitude, c.spike, 1
    FROM location_overland o LEFT JOIN location_track_clean c ON c.overland_id = o.id
    WHERE o.timestamp >= ? AND o.timestamp <= ?
      AND NOT EXISTS (SELECT 1 FROM location_noise n WHERE n.overland_id = o.id)
    UNION ALL
    SELECT s.timestamp, s.latitude, s.longitude, NULL, NULL, NULL, NULL, 0
    FROM location_shortcuts s
    WHERE s.timestamp >= ? AND s.timestamp <= ?
      AND NOT EXISTS (SELECT 1 FROM location_overland o2 WHERE o2.timestamp BETWEEN
                      strftime('%Y-%m-%dT%H:%M:%SZ', s.timestamp, '-3 minutes') AND
                      strftime('%Y-%m-%dT%H:%M:%SZ', s.timestamp, '+3 minutes'))
    ORDER BY 1
"""


def _points(conn, start: str, end: str) -> list[tuple]:
    return [tuple(r) for r in conn.execute(POINTS_SQL, (start, end, start, end))]


def _haversine_m(lat1, lon1, lat2, lon2) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    return 2 * 6_371_000 * math.asin(min(1.0, math.sqrt(a)))


def path_m(points: list[tuple]) -> float:
    """Metres along (seconds, lat, lon) points in time order, without wobble and impossible hops."""
    total = 0.0
    for (t0, lat0, lon0), (t1, lat1, lon1) in zip(points, points[1:]):
        metres = _haversine_m(lat0, lon0, lat1, lon1)
        if metres >= MIN_HOP_M and t1 > t0 and metres / (t1 - t0) <= MAX_SPEED_MS:
            total += metres
    return total


def simplify(points: list[tuple]) -> list[tuple]:
    """Drop repeated pings, then points within about 12 m of the line (Douglas-Peucker). Keeps the first and last."""
    if len(points) <= 2:
        return points
    kept = [points[0]]
    for t, lat, lon in points[1:-1]:
        t0, lat0, lon0 = kept[-1]
        dy = (lat - lat0) * 111_000
        dx = (lon - lon0) * 111_000 * math.cos(math.radians((lat0 + lat) / 2))
        if math.sqrt(dy ** 2 + dx ** 2) >= DEDUPE_M or abs(t - t0) >= DEDUPE_S:
            kept.append((t, lat, lon))
    kept.append(points[-1])

    keep = [False] * len(kept)
    keep[0] = keep[-1] = True
    todo = [(0, len(kept) - 1)]
    while todo:
        first, last = todo.pop()
        (_, y1, x1), (_, y2, x2) = kept[first], kept[last]
        dx, dy = x2 - x1, y2 - y1
        length = math.sqrt(dx ** 2 + dy ** 2)
        far, at = 0.0, 0
        for i in range(first + 1, last):
            _, y0, x0 = kept[i]
            d = abs(dy * x0 - dx * y0 + x2 * y1 - y2 * x1) / length if length else math.sqrt((x0 - x1) ** 2 + (y0 - y1) ** 2)
            if d > far:
                far, at = d, i
        if far > TOLERANCE_DEG:
            keep[at] = True
            todo += [(first, at), (at, last)]
    return [p for p, k in zip(kept, keep) if k]


def hour_row(hour: str, points: list[tuple]) -> tuple:
    """One row of location_hours from the hour's POINTS_SQL rows."""
    def secs(ts):
        return int(ts[14:16]) * 60 + int(ts[17:19])
    good = [(secs(p[0]), p[1], p[2], p[0]) for p in points if p[7] and (p[3] or 0) <= MAX_ACCURACY_M]
    line = simplify([(secs(p[0]), p[1], p[2]) if p[4] is None else (secs(p[0]), p[4], p[5]) for p in points if not p[6]])
    ends = (good[0][3], good[0][1], good[0][2], good[-1][3], good[-1][1], good[-1][2]) if good else (None,) * 6
    return (hour, len(points), path_m([g[:3] for g in good]), *ends, json.dumps(line, separators=(",", ":")))


def stay_shape(points: list[tuple], lat: float, lon: float, radius_m) -> tuple[float, float, int]:
    """(lat, lon, radius) of where the phone was: the mean of the points inside the place, and the radius holding 80%."""
    place_r = radius_m or DEFAULT_PLACE_RADIUS_M
    inside = [(p[1], p[2]) for p in points if _haversine_m(lat, lon, p[1], p[2]) <= place_r]
    if not inside:
        return lat, lon, STAY_MIN_RADIUS_M
    mean_lat, mean_lon = sum(p[0] for p in inside) / len(inside), sum(p[1] for p in inside) / len(inside)
    d = sorted(_haversine_m(mean_lat, mean_lon, *p) for p in inside)
    r = d[min(len(d) - 1, int(STAY_SPREAD_QUANTILE * (len(d) - 1)))]
    return mean_lat, mean_lon, int(round(min(max(r, STAY_MIN_RADIUS_M), place_r)))


def visits_with_keys(rows) -> list[dict]:
    """Adds ``after`` and ``key`` to visits in order of arrival. Where visits overlap, a point belongs to the earlier
    one, so a visit's own points start after every earlier visit has ended."""
    out, ended = [], ""
    for r in rows:
        v = dict(r)
        v["after"] = ended if ended >= v["arrived_at"] else ""
        v["key"] = "|".join(str(v[k]) for k in ("arrived_at", "departed_at", "after", "latitude", "longitude", "radius_m"))
        ended = max(ended, v["departed_at"] or "9")
        out.append(v)
    return out


def forget_hours(conn, start: str, end: str) -> None:
    """Delete the hours touching [start, end], in the caller's transaction: their cleaned track has changed."""
    conn.execute("DELETE FROM location_hours WHERE hour >= ? AND hour <= ?", (start[:13], end[:13]))


def _fill_hours(conn, now: datetime) -> int:
    first = conn.execute("SELECT MIN(timestamp) FROM location_overland").fetchone()[0]
    if first is None:
        return 0
    have = {r[0] for r in conn.execute("SELECT hour FROM location_hours")}
    missing, hour = [], now.replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)
    while len(missing) < HOURS_PER_RUN and (key := hour.strftime("%Y-%m-%dT%H")) >= first[:13]:
        if key not in have:
            missing.append(key)
        hour -= timedelta(hours=1)
    for i in range(0, len(missing), HOURS_PER_COMMIT):
        conn.execute("BEGIN IMMEDIATE")            # so no fix can arrive between the read and the write
        conn.executemany("INSERT OR REPLACE INTO location_hours VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                         [hour_row(h, _points(conn, f"{h}:00:00Z", f"{h}:59:59Z")) for h in missing[i:i + HOURS_PER_COMMIT]])
        conn.commit()
    return len(missing)


def _fill_stays(conn) -> int:
    conn.execute("BEGIN IMMEDIATE")
    visits = visits_with_keys(conn.execute("""
        SELECT v.id, v.arrived_at, v.departed_at, k.latitude, k.longitude, k.radius_m
        FROM place_visits_cleaned v JOIN known_places k ON k.id = v.known_place_id ORDER BY v.arrived_at, v.id
    """))
    have = {r[0]: r[1] for r in conn.execute("SELECT visit_id, visit_key FROM location_stay_shapes")}
    closed = [v for v in visits if v["departed_at"]]
    conn.executemany("DELETE FROM location_stay_shapes WHERE visit_id = ?", [(i,) for i in have.keys() - {v["id"] for v in closed}])
    stale = [v for v in reversed(closed) if have.get(v["id"]) != v["key"]][:STAYS_PER_RUN]
    for v in stale:
        points = [p for p in _points(conn, v["arrived_at"], v["departed_at"]) if p[0] > v["after"]]
        conn.execute("INSERT OR REPLACE INTO location_stay_shapes VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                     (v["id"], v["key"], v["arrived_at"], v["departed_at"], len(points),
                      *stay_shape(points, v["latitude"], v["longitude"], v["radius_m"])))
    conn.commit()
    return len(stale)


def fill(now: datetime | None = None) -> dict:
    """Write missing finished hours and visits, newest first. Returns how many of each."""
    conn = get_conn()
    try:
        return {"hours": _fill_hours(conn, now or datetime.now(timezone.utc)), "stays": _fill_stays(conn)}
    finally:
        conn.close()
