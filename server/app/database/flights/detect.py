"""
database/flights/detect.py
~~~~~~~~~~~~~~~~~~~~~~~~~~
Finds stretches of the location track that moved at plane speed, and compares one with a flight already on record.
Nothing here writes: what is found goes to the Review queue (database/review/detected_flight.py).
"""

from datetime import datetime, timezone as dt_timezone

from config.general import FLIGHT_DISTANCE_MIN_KM, FLIGHT_SPEED_MIN_KMH
from database.flights.airports import airport
from util import haversine_km

SAMPLE_SECS = 300       # one fix per five minutes: GPS wobble between close fixes cannot look like plane speed
JOIN_SECS = 1800        # fast stretches this close together are one flight
SETTLE_SECS = 1800      # wait for fixes this long after landing, so a flight still in the air is not raised
EDGE_KMH = 100.0        # climb and descent: the ends are followed out this far below plane speed,
EDGE_SECS = 1200        # for no longer than this, so they land nearer the airport
MATCH_KM = 100.0        # an airport this close to where the track left or landed agrees with it
MATCH_SECS = 6 * 3600   # recorded times this close agree with the track (delays, and gaps in logging)
NEAR_SECS = 24 * 3600   # one airport agreeing within a day is still worth asking about


def epoch(ts: str) -> float:
    dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    return (dt if dt.tzinfo else dt.replace(tzinfo=dt_timezone.utc)).timestamp()


def iso(t: float) -> str:
    return datetime.fromtimestamp(t, dt_timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _sampled(rows):
    last = None
    for ts, lat, lon in rows:
        t = epoch(ts)
        if last is None or t - last >= SAMPLE_SECS:
            last = t
            yield t, lat, lon


def _speed_at_least(a: tuple, b: tuple, kmh: float) -> bool:
    return haversine_km(a[1], a[2], b[1], b[2]) >= kmh * (b[0] - a[0]) / 3600


def _edge(points: list, i: int, step: int) -> int:
    """Walk from a fast stretch's end while the phone is still clearly moving."""
    j = i
    while (0 <= j + step < len(points) and abs(points[j + step][0] - points[i][0]) <= EDGE_SECS
           and _speed_at_least(*sorted((points[j], points[j + step])), EDGE_KMH)):
        j += step
    return j


def find_moves(conn, since: str | None = None) -> list[dict]:
    """Moves of at least FLIGHT_DISTANCE_MIN_KM at FLIGHT_SPEED_MIN_KMH or faster, oldest first."""
    rows = conn.execute(
        "SELECT timestamp, latitude, longitude FROM location_overland_cleaned WHERE timestamp >= ? ORDER BY timestamp",
        (since or "",))
    points = list(_sampled((r[0], r[1], r[2]) for r in rows))
    runs: list[list[int]] = []          # [first, last] point of each fast stretch
    for i in range(1, len(points)):
        if _speed_at_least(points[i - 1], points[i], FLIGHT_SPEED_MIN_KMH):
            if runs and points[i - 1][0] - points[runs[-1][1]][0] <= JOIN_SECS:
                runs[-1][1] = i
            else:
                runs.append([i - 1, i])

    moves = []
    for first, last in runs:
        (t0, lat0, lon0), (t1, lat1, lon1) = points[first], points[last]
        km = haversine_km(lat0, lon0, lat1, lon1)
        if km < FLIGHT_DISTANCE_MIN_KM or km < FLIGHT_SPEED_MIN_KMH * (t1 - t0) / 3600:
            continue
        if points[-1][0] - t1 < SETTLE_SECS:
            continue
        track = points[_edge(points, first, -1):_edge(points, last, 1) + 1]
        (t0, lat0, lon0), (t1, lat1, lon1) = track[0], track[-1]
        moves.append({"start_ts": iso(t0), "end_ts": iso(t1), "start_lat": lat0, "start_lon": lon0,
                      "end_lat": lat1, "end_lon": lon1, "distance_km": round(haversine_km(lat0, lon0, lat1, lon1), 1),
                      "track": [[round(p[1], 4), round(p[2], 4)] for p in track]})
    return moves


def compare(move: dict, flight: dict) -> tuple[str | None, int]:
    """("full" | "partial" | None, how many airports agree) for one recorded flight against one move."""
    def near(iata, lat, lon) -> bool:
        a = airport(iata)
        return bool(a) and haversine_km(a["lat"], a["lon"], lat, lon) <= MATCH_KM

    from_ok = near(flight["origin_iata"], move["start_lat"], move["start_lon"])
    to_ok = near(flight["destination_iata"], move["end_lat"], move["end_lon"])
    start, end = epoch(move["start_ts"]), epoch(move["end_ts"])
    departed, arrived = epoch(flight["departed_at"]), epoch(flight["arrived_at"])
    if from_ok and to_ok and abs(departed - start) <= MATCH_SECS and abs(arrived - end) <= MATCH_SECS:
        return "full", 2
    overlaps = departed < end and start < arrived
    if overlaps or ((from_ok or to_ok) and abs(departed - start) <= NEAR_SECS):
        return "partial", from_ok + to_ok
    return None, 0


def match(conn, move: dict) -> tuple[str | None, dict | None]:
    """The best recorded flight for a move: a full match if there is one, else the closest partial one."""
    best: tuple = (None, None)
    best_rank = None
    for row in conn.execute("SELECT * FROM flights"):
        flight = dict(row)
        kind, airports = compare(move, flight)
        if kind is None:
            continue
        rank = (kind == "full", airports, -abs(epoch(flight["departed_at"]) - epoch(move["start_ts"])))
        if best_rank is None or rank > best_rank:
            best, best_rank = (kind, flight), rank
    return best
