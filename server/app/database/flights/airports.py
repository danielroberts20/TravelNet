"""
database/flights/airports.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Airport lookups and the one way a flight row is built from airport codes and times, shared by the manual upload route
and the Review queue.
"""

from datetime import datetime, timezone as dt_timezone
from functools import lru_cache
from zoneinfo import ZoneInfo

import airportsdata  # type: ignore
from timezonefinder import TimezoneFinder  # type: ignore

from database.flights.table import FlightRecord
from util import haversine_km

NEAREST_MAX_KM = 100.0


@lru_cache(maxsize=1)
def _airports() -> dict:
    return airportsdata.load("IATA")


@lru_cache(maxsize=1)
def _finder() -> TimezoneFinder:
    return TimezoneFinder()


def airport(iata: str | None) -> dict | None:
    return _airports().get((iata or "").upper().strip())


def nearest_airport(lat: float, lon: float) -> dict | None:
    """The closest airport with an IATA code, or None if there is none within NEAREST_MAX_KM. A guess to be edited."""
    close = [a for a in _airports().values() if abs(a["lat"] - lat) < 2]
    best = min(close, key=lambda a: haversine_km(lat, lon, a["lat"], a["lon"]), default=None)
    if best is None or haversine_km(lat, lon, best["lat"], best["lon"]) > NEAREST_MAX_KM:
        return None
    return best


def to_utc(ts: str, lat: float, lon: float) -> datetime:
    """Parse a timestamp to UTC. Naive strings are local time at (lat, lon). Raises ValueError."""
    dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        tz_name = _finder().timezone_at(lat=lat, lng=lon)
        if tz_name is None:
            raise ValueError(f"Could not determine timezone at {lat},{lon}")
        dt = dt.replace(tzinfo=ZoneInfo(tz_name))
    return dt.astimezone(dt_timezone.utc)


def build_record(origin_iata: str, destination_iata: str, departed_at: str, arrived_at: str,
                 source: str = "manual", **extra) -> FlightRecord:
    """A flight row with city, country, duration and distance filled in. ``extra`` holds any other FlightRecord field;
    empty values are ignored. Raises ValueError for an unknown airport code or an unreadable time."""
    origin_iata, destination_iata = origin_iata.upper().strip(), destination_iata.upper().strip()
    o, d = airport(origin_iata), airport(destination_iata)
    if o is None:
        raise ValueError(f"Unknown IATA code: {origin_iata}")
    if d is None:
        raise ValueError(f"Unknown IATA code: {destination_iata}")
    departed = to_utc(departed_at, o["lat"], o["lon"])
    arrived = to_utc(arrived_at, d["lat"], d["lon"])
    fields = {"origin_city": o["city"], "destination_city": d["city"],
              "origin_country": o["country"], "destination_country": d["country"]}
    fields.update({k: v for k, v in extra.items() if v not in (None, "")})
    return FlightRecord(
        origin_iata=origin_iata, destination_iata=destination_iata,
        departed_at=departed.strftime("%Y-%m-%dT%H:%M:%SZ"), arrived_at=arrived.strftime("%Y-%m-%dT%H:%M:%SZ"),
        duration_mins=round((arrived - departed).total_seconds() / 60),
        distance_km=round(haversine_km(o["lat"], o["lon"], d["lat"], d["lon"]), 1),
        source=source, **fields,
    )
