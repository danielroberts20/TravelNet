"""
ml/features/journeys.py
~~~~~~~~~~~~~~~~~~~~~~~
Journeys (ml_location_segments): the track split wherever it falls silent for over 10 minutes or stops for over 3, each
with its features and a mode guessed from speed. Flights come from the flights table. The owner's answers (ml_labels)
are re-attached after every rebuild, so a label survives a different split.

rebuild(conn, from_date, to_date) is idempotent and reads three local days at a time, one day written per step.
"""
from __future__ import annotations

import json
import math
from bisect import bisect_left
from datetime import datetime, timezone

from config.editable import get_value
from ml.features.common import Days, dist, epoch, iso, shift

KIND = "ml_journey_mode"       # the review kind and the ml_labels kind
RULE_VERSION = "rule-1"
GAP_SECS = 600                 # a silence longer than this ends a journey
STOP_SECS = 180                # staying within STOP_RADIUS_M for longer than this is a stop
STOP_RADIUS_M = 60
SLOW_MPS = 0.5                 # a silence over STOP_SECS that covered less than this speed was a stop too
MIN_DISTANCE_M = 300           # anything smaller than all three of these is jitter or pottering, not a journey
MIN_SECS = 120
MIN_REACH_M = 150              # furthest point from the start, so a round trip still counts
MAX_ACCURACY_M = 100
STILL_KPH = 1.8                # below this the traveller is standing
MARGIN_SECS = 86400            # fixes read either side of a day, so a journey across midnight is seen whole
FLIGHT_SLACK_SECS = 3600       # flight times are approximate: plane-speed track this close to one is the flight
MATCH_SHARE = 0.5              # overlap, against the longer range, at which two time ranges are the same journey

# The fastest a mode goes (90th percentile speed, km/h) before the next one up is guessed. Editable in config/general.py.
LIMITS = {"walk": ("LOC_JOURNEY_WALK_KPH", 7.5), "run": ("LOC_JOURNEY_RUN_KPH", 15.0),
          "cycle": ("LOC_JOURNEY_CYCLE_KPH", 30.0), "road": ("LOC_JOURNEY_ROAD_KPH", 250.0)}


def load_track(conn, start_ts: str, end_ts: str) -> list[dict]:
    """Cleaned fixes in [start_ts, end_ts), oldest first. Never the smoothed track."""
    rows = conn.execute("""
        SELECT timestamp, latitude, longitude, speed, altitude, motion FROM location_overland_cleaned
        WHERE timestamp >= ? AND timestamp < ? AND (horizontal_accuracy IS NULL OR horizontal_accuracy <= ?)
        ORDER BY timestamp, id
    """, (start_ts, end_ts, MAX_ACCURACY_M)).fetchall()
    return [{"t": epoch(r[0]), "latitude": r[1], "longitude": r[2], "speed": r[3], "altitude": r[4], "motion": r[5]}
            for r in rows]


def split(fixes: list[dict]) -> list[list[dict]]:
    """The moving stretches of a track. A stretch runs from the last fix before leaving to the last one that moved."""
    out: list[list[dict]] = []
    current: list[dict] = []
    anchor = previous = None     # the anchor is the last fix that was more than STOP_RADIUS_M from the one before it

    def close():
        if current:
            out.append([f for f in current if f["t"] <= anchor["t"]])
            current.clear()

    for p in fixes:
        if previous is None or p["t"] - previous["t"] > GAP_SECS:
            close()
            anchor = p
        else:
            quiet = p["t"] - previous["t"]
            silent = quiet > STOP_SECS
            if current and silent and dist(previous, p) < SLOW_MPS * quiet:
                close()
                anchor = p
            elif dist(anchor, p) > STOP_RADIUS_M:
                if not current and not silent:      # after a silence the departure time is unknown: start here
                    current.append(previous)
                current.append(p)
                anchor = p
            elif current:
                if p["t"] - anchor["t"] > STOP_SECS:
                    close()
                else:
                    current.append(p)
        previous = p
    close()
    return out


def path_m(track: list[dict]) -> float:
    return sum(dist(a, b) for a, b in zip(track, track[1:]))


def worth_keeping(track: list[dict]) -> bool:
    return (len(track) > 1 and track[-1]["t"] - track[0]["t"] >= MIN_SECS and path_m(track) >= MIN_DISTANCE_M
            and max(dist(track[0], p) for p in track) >= MIN_REACH_M)


def _percentile(weighted: list[tuple[float, float]], share: float) -> float:
    total, seen = sum(w for _, w in weighted), 0.0
    for value, weight in sorted(weighted):
        seen += weight
        if seen >= share * total:
            return value
    return 0.0


def _motions(track: list[dict]) -> dict[str, float]:
    counts: dict[str, int] = {}
    labelled = 0
    for p in track:
        try:
            names = json.loads(p["motion"]) if p["motion"] else []
        except ValueError:
            names = [p["motion"]]
        if isinstance(names, str):
            names = [names]
        labelled += bool(names)
        for name in names:
            counts[name] = counts.get(name, 0) + 1
    return {name: round(n / labelled, 3) for name, n in sorted(counts.items())}


def features(track: list[dict]) -> dict:
    """What describes a journey. Speeds are weighted by time; the phone's own speed is used for ordinary sampling."""
    speeds: list[tuple[float, float]] = []
    for a, b in zip(track, track[1:]):
        secs = b["t"] - a["t"]
        if secs <= 0:
            continue
        own = b["speed"] if secs <= 60 and b["speed"] is not None and b["speed"] >= 0 else None
        speeds.append(((own if own is not None else dist(a, b) / secs) * 3.6, secs))
    total = sum(w for _, w in speeds) or 1.0
    average = sum(v * w for v, w in speeds) / total
    distance, duration = path_m(track), track[-1]["t"] - track[0]["t"]
    heights = [p["altitude"] for p in track if p["altitude"] is not None]
    return {
        "n_fixes": len(track),
        "duration_mins": round(duration / 60, 2),
        "distance_m": round(distance, 1),
        "mean_kph": round(distance / duration * 3.6, 2) if duration else 0.0,
        "p90_kph": round(_percentile(speeds, 0.9), 2),
        "top_kph": round(_percentile(speeds, 0.98), 2),
        "speed_sd_kph": round(math.sqrt(sum(w * (v - average) ** 2 for v, w in speeds) / total), 2),
        "stop_share": round(sum(w for v, w in speeds if v < STILL_KPH) / total, 3),
        "straightness": round(dist(track[0], track[-1]) / distance, 3) if distance else 0.0,
        "alt_change_m": round(heights[-1] - heights[0], 1) if heights else None,
        "alt_range_m": round(max(heights) - min(heights), 1) if heights else None,
        "motion": _motions(track),
    }


def limits() -> dict[str, float]:
    return {mode: float(get_value(name, default)) for mode, (name, default) in LIMITS.items()}


def rule_mode(found: dict, top: dict[str, float]) -> str:
    """walk, run, cycle, road or unknown, from speed. Unknown where there is too little to go on, or where the speed
    says on foot or bike and the phone mostly said driving (slow traffic)."""
    if found["n_fixes"] < 4:
        return "unknown"
    mode = next((m for m in ("walk", "run", "cycle", "road") if found["p90_kph"] <= top[m]), "unknown")
    if mode in ("walk", "run", "cycle") and found["motion"].get("driving", 0) > 0.5:
        return "unknown"
    return mode


def _contradicted(conn, flight: dict) -> bool:
    """A flight row the track disagrees with: the fixes either side of its times are nowhere near far enough apart."""
    if not flight["distance_km"]:
        return False
    before = conn.execute("SELECT latitude, longitude FROM location_overland_cleaned WHERE timestamp <= ? AND "
                          "timestamp >= ? ORDER BY timestamp DESC LIMIT 1",
                          (iso(flight["start"]), iso(flight["start"] - MARGIN_SECS))).fetchone()
    after = conn.execute("SELECT latitude, longitude FROM location_overland_cleaned WHERE timestamp >= ? AND "
                         "timestamp <= ? ORDER BY timestamp LIMIT 1",
                         (iso(flight["end"]), iso(flight["end"] + MARGIN_SECS))).fetchone()
    if not before or not after:
        return False
    moved = dist({"latitude": before[0], "longitude": before[1]}, {"latitude": after[0], "longitude": after[1]})
    return moved < 500 * flight["distance_km"]       # under half the flight's distance, in metres


def load_flights(conn) -> list[dict]:
    """Flights to show as journeys: one per time range (a manual row beats a detected one), none the track disproves."""
    rows = conn.execute("SELECT departed_at, arrived_at, distance_km, source FROM flights "
                        "ORDER BY CASE source WHEN 'manual' THEN 0 ELSE 1 END, departed_at").fetchall()
    out: list[dict] = []
    for departed, arrived, distance_km, _ in rows:
        if not departed or not arrived:
            continue
        flight = {"start": epoch(departed), "end": epoch(arrived), "distance_km": distance_km}
        if flight["end"] <= flight["start"] or _contradicted(conn, flight):
            continue
        if not any(flight["start"] < f["end"] and f["start"] < flight["end"] for f in out):
            out.append(flight)
    return out


def _flight_row(flight: dict) -> dict:
    minutes = (flight["end"] - flight["start"]) / 60
    distance = flight["distance_km"] * 1000 if flight["distance_km"] else None
    speed = distance / 1000 / (minutes / 60) if distance else None
    found = {"duration_mins": round(minutes, 2), "distance_m": distance, "rule_mode": "flight", "from_flights": True}
    return {"start_ts": iso(flight["start"]), "end_ts": iso(flight["end"]), "mode": "flight", "distance_m": distance,
            "duration_mins": round(minutes, 2), "mean_speed_kph": round(speed, 2) if speed else None,
            "features_json": json.dumps(found)}


def day_rows(conn, start: float, end: float, flights: list[dict], top: dict[str, float]) -> list[dict]:
    """The journeys that begin in [start, end)."""
    track = [p for p in load_track(conn, iso(start - MARGIN_SECS), iso(end + MARGIN_SECS))
             if not any(f["start"] <= p["t"] <= f["end"] for f in flights)]
    out = []
    for journey in split(track):
        if not journey or not start <= journey[0]["t"] < end or not worth_keeping(journey):
            continue
        found = features(journey)
        if found["p90_kph"] > top["road"] and any(
                journey[0]["t"] < f["end"] + FLIGHT_SLACK_SECS and f["start"] - FLIGHT_SLACK_SECS < journey[-1]["t"]
                for f in flights):
            continue
        found["rule_mode"] = rule_mode(found, top)
        out.append({"start_ts": iso(journey[0]["t"]), "end_ts": iso(journey[-1]["t"]), "mode": found["rule_mode"],
                    "distance_m": found["distance_m"], "duration_mins": found["duration_mins"],
                    "mean_speed_kph": found["mean_kph"], "features_json": json.dumps(found)})
    out += [_flight_row(f) for f in flights if start <= f["start"] < end]
    return sorted(out, key=lambda r: r["start_ts"])


def same_journey(a_start: str, a_end: str, b_start: str, b_end: str) -> float:
    """The seconds two ranges share, or 0 when that is under half of the longer one."""
    return _shared(epoch(a_start), epoch(a_end), epoch(b_start), epoch(b_end))


def _shared(a0: float, a1: float, b0: float, b1: float) -> float:
    shared, longest = min(a1, b1) - max(a0, b0), max(a1 - a0, b1 - b0)
    return shared if longest > 0 and shared >= MATCH_SHARE * longest else 0.0


def apply_labels(conn) -> int:
    """Put each live label on the journey it matches best, and give journeys that lost theirs the rule's guess back.
    Returns the number of journeys labelled. Does not commit."""
    rows = conn.execute("SELECT id, start_ts, end_ts, mode, source, features_json FROM ml_location_segments").fetchall()
    labels = conn.execute("SELECT start_ts, end_ts, value FROM ml_labels WHERE kind = ? AND superseded_by IS NULL "
                          "ORDER BY id", (KIND,)).fetchall()
    # Each time is read once and each label is compared only with the journeys that can overlap it: every label
    # against every journey took seconds per save.
    spans = sorted((epoch(r[1]), epoch(r[2]), r[0]) for r in rows)
    starts = [b0 for b0, _, _ in spans]
    longest = max((b1 - b0 for b0, b1, _ in spans), default=0.0)
    wanted = {}
    for start_ts, end_ts, value in labels:
        a0, a1 = epoch(start_ts), epoch(end_ts)
        near = spans[bisect_left(starts, a0 - longest):bisect_left(starts, a1)]
        shared, best = max(((_shared(a0, a1, b0, b1), row_id) for b0, b1, row_id in near), default=(0.0, None))
        if shared:
            wanted[best] = value
    for row_id, _, _, mode, source, found in rows:
        if row_id in wanted:
            if (mode, source) != (wanted[row_id], "label"):
                conn.execute("UPDATE ml_location_segments SET mode = ?, source = 'label' WHERE id = ?",
                             (wanted[row_id], row_id))
        elif source == "label":
            conn.execute("UPDATE ml_location_segments SET mode = ?, source = 'rule' WHERE id = ?",
                         (json.loads(found or "{}").get("rule_mode", "unknown"), row_id))
    return len(wanted)


def rebuild(conn, from_date: str | None = None, to_date: str | None = None, *, now: datetime | None = None) -> dict:
    """Rebuild the journeys that begin on the local days [from_date, to_date] (default: up to yesterday). An empty
    table is filled from the first GPS fix, whatever from_date says. Commits a day at a time."""
    days = Days(conn)
    first = conn.execute("SELECT MIN(timestamp) FROM location_overland_cleaned").fetchone()[0]
    if first is None:
        return {"days": 0, "journeys": 0}
    first_date = days.date_of(epoch(first))
    to_date = to_date or shift(days.date_of((now or datetime.now(timezone.utc)).timestamp()), -1)
    if conn.execute("SELECT 1 FROM ml_location_segments LIMIT 1").fetchone() is None:
        from_date = None
    from_date = max(from_date or first_date, first_date)

    flights, top = load_flights(conn), limits()
    day, n_days, n_journeys = from_date, 0, 0
    while day <= to_date:
        start, end = days.bounds(day)
        rows = day_rows(conn, start, end, flights, top)
        conn.execute("DELETE FROM ml_location_segments WHERE start_ts >= ? AND start_ts < ?", (iso(start), iso(end)))
        conn.executemany(
            "INSERT INTO ml_location_segments (start_ts, end_ts, mode, distance_m, duration_mins, mean_speed_kph, "
            "source, model_version, features_json) VALUES (:start_ts, :end_ts, :mode, :distance_m, :duration_mins, "
            f":mean_speed_kph, 'rule', '{RULE_VERSION}', :features_json)", rows)
        apply_labels(conn)
        conn.commit()
        day, n_days, n_journeys = shift(day, 1), n_days + 1, n_journeys + len(rows)
    return {"days": n_days, "journeys": n_journeys, "from": from_date, "to": to_date}
