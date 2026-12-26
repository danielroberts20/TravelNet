"""
ml/features/stay_points.py
~~~~~~~~~~~~~~~~~~~~~~~~~~
Clean stops (ml_stay_points): time spent within LOC_STAY_RADIUS_M of where it began for LOC_STAY_MIN_MINS or more. GPS
wander cuts one stay into several of these, so a stop that follows on within SAMPLE_GAP_SECS, centred within
LOC_STAY_RADIUS_M of the stay so far, is joined to it.

The GPS is read a day at a time. The stretch still open at the end of one day is carried into the next, so the result
is the same as scanning everything at once. A rebuild starts at the last stored stop before its window, where a scan
of everything would also be starting afresh.
"""
from __future__ import annotations

from config import general
from database.review.sub_place_scan import still_stretches
from ml.features.common import FEATURE_VERSION, SAMPLE_GAP_SECS, Days, Places, dist, epoch, iso, load_fixes

DAY_SECS = 86400
COLUMNS = ("start_ts", "end_ts", "local_date", "tz", "lat", "lon", "spread_m", "n_points", "duration_mins",
           "visit_id", "known_place_id", "feature_version")


def _split(points: list[dict]) -> list[list[dict]]:
    """Cut where the record breaks: a silence too long to count as covered cannot be inside one stop."""
    parts: list[list[dict]] = []
    for p in points:
        if not parts or p["t"] - parts[-1][-1]["t"] > general.LOC_GAP_COVERED_HOURS * 3600:
            parts.append([])
        parts[-1].append(p)
    return parts


def _open_from(points: list[dict], first: int, radius_m: float) -> int:
    """The first point from ``first`` whose stretch runs to the end, so later fixes could still extend it."""
    for i in range(first, len(points)):
        if all(dist(points[i], p) <= radius_m for p in points[i + 1:]):
            return i
    return len(points)


def _follows(a: dict, b: dict) -> bool:
    return (epoch(b["from"]) - epoch(a["to"]) <= SAMPLE_GAP_SECS
            and dist(a, b) <= general.LOC_STAY_RADIUS_M)


def join(stretches: list[dict]) -> list[dict]:
    """The stays: each stretch that follows on from the stay before it, at the same spot, becomes part of it. The spot is
    the centre of the whole stay so far, so a slow walk does not chain into one stop."""
    out: list[dict] = []
    for s in stretches:
        if out and _follows(out[-1], s):
            stay = out[-1]
            n, m = len(stay["points"]), len(s["points"])
            stay.update(latitude=(stay["latitude"] * n + s["latitude"] * m) / (n + m),
                        longitude=(stay["longitude"] * n + s["longitude"] * m) / (n + m),
                        points=stay["points"] + s["points"], to=s["to"],
                        minutes=(epoch(s["to"]) - epoch(stay["from"])) / 60)
        else:
            out.append(dict(s))
    return out


def _settled_by(stays: list[dict], until_t: float, read_to: float) -> bool:
    """Whether nothing after read_to could still be joined to the last stay that starts before until_t."""
    before = [s for s in stays if epoch(s["from"]) < until_t]
    return not before or len(before) < len(stays) or read_to - epoch(before[-1]["to"]) > SAMPLE_GAP_SECS


def scan(conn, from_t: float, until_t: float) -> list[dict]:
    """Stays starting in [from_t, until_t), read past until_t for as long as one is still open."""
    radius, min_mins = general.LOC_STAY_RADIUS_M, general.LOC_STAY_MIN_MINS
    last = conn.execute("SELECT MAX(timestamp) FROM location_overland_cleaned").fetchone()[0]
    if last is None:
        return []
    out, carry, chunk = [], [], from_t
    while True:
        chunk_end = (chunk // DAY_SECS + 1) * DAY_SECS
        final = chunk_end > epoch(last)
        parts = _split(carry + load_fixes(conn, iso(chunk), iso(chunk_end)))
        carry = []
        for k, part in enumerate(parts):
            found = still_stretches(part, radius, min_mins)
            if k < len(parts) - 1 or final:
                out += found
            elif found and found[-1]["to"] == part[-1]["timestamp"]:
                out += found[:-1]
                carry = found[-1]["points"]
            else:
                out += found
                done = 0
                if found:
                    done = next(i for i, p in enumerate(part) if p is found[-1]["points"][-1]) + 1
                carry = part[_open_from(part, done, radius):]
        if final or (chunk_end >= until_t and (not carry or carry[0]["t"] >= until_t)):
            stays = join(out)
            if final or _settled_by(stays, until_t, carry[0]["t"] if carry else chunk_end):
                return [s for s in stays if epoch(s["from"]) < until_t]
        chunk = chunk_end


def _visit_for(start: float, end: float, visits: list[dict]) -> dict | None:
    best, best_overlap = None, 0.0
    for v in visits:
        overlap = min(end, v["end"]) - max(start, v["start"])
        if overlap > best_overlap:
            best, best_overlap = v, overlap
    return best


def _row(stretch: dict, days: Days, places: Places, visits: list[dict]) -> dict:
    start, end = epoch(stretch["from"]), epoch(stretch["to"])
    spread = sorted(dist(stretch, p) for p in stretch["points"])
    day = days.date_of(start)
    visit = _visit_for(start, end, visits)
    return {"start_ts": stretch["from"], "end_ts": stretch["to"], "local_date": day, "tz": days.ctx(day)["timezone"],
            "lat": round(stretch["latitude"], 6), "lon": round(stretch["longitude"], 6),
            "spread_m": round(spread[int(0.9 * (len(spread) - 1))], 1), "n_points": len(stretch["points"]),
            "duration_mins": round(stretch["minutes"], 1), "visit_id": visit["id"] if visit else None,
            "known_place_id": places.pinned(stretch) or (visit["place_id"] if visit else places.nearest(stretch)),
            "feature_version": FEATURE_VERSION}


def rebuild(conn, days: Days, places: Places, visits: list[dict], from_date: str, to_date: str) -> int:
    """Write the stops of the window. Ids of unchanged stops do not change. Commits."""
    window_start = iso(days.start(from_date))
    anchor = conn.execute("SELECT MAX(start_ts) FROM ml_stay_points WHERE start_ts < ?", (window_start,)).fetchone()[0]
    if anchor is None:
        first = conn.execute("SELECT MIN(timestamp) FROM location_overland_cleaned").fetchone()[0]
        anchor = first
    if anchor is None:
        return 0
    until = days.bounds(to_date)[1]
    rows = [_row(s, days, places, visits) for s in scan(conn, epoch(anchor), until)]
    upper = max([iso(until)] + [r["end_ts"] for r in rows])
    keep = {r["start_ts"] for r in rows}
    stored = conn.execute("SELECT start_ts FROM ml_stay_points WHERE start_ts >= ? AND start_ts < ?",
                          (anchor, upper)).fetchall()
    conn.executemany("DELETE FROM ml_stay_points WHERE start_ts = ?", [(r[0],) for r in stored if r[0] not in keep])
    updates = ", ".join(f"{c} = excluded.{c}" for c in COLUMNS[1:])
    conn.executemany(
        f"INSERT INTO ml_stay_points ({', '.join(COLUMNS)}) VALUES ({', '.join(':' + c for c in COLUMNS)}) "
        f"ON CONFLICT(start_ts) DO UPDATE SET {updates}", rows)
    conn.commit()
    return len(rows)
