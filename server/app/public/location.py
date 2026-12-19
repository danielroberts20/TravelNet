"""
public/location.py
~~~~~~~~~~~~~~~~~~~
Query logic for the public location endpoint. Built for Constellation
(a separate app) to compute a "how far apart are we right now" stat.

Nothing here ever exposes a raw location_unified row, and the answer for a given place never changes:

* The world is cut into a grid of ~PUBLIC_LOCATION_CELL_KM cells. A real position is snapped to the centre of its
  cell and a FIXED offset is added, derived from a keyed hash (HMAC) of the cell. Every request for the same area
  therefore returns the same point, so averaging any number of requests recovers nothing finer than the cell.
  (The earlier version re-rolled random jitter on every call, which averaging defeats: audit TN-004.)
* Only positions at least PUBLIC_LOCATION_DELAY_HOURS old are used, so the endpoint cannot be used to follow the
  owner in real time.
* History (`since`) is capped to PUBLIC_LOCATION_HISTORY_MAX_DAYS and collapsed to one point per cell visit.
"""

import hashlib
import hmac
import logging
import math
import sqlite3
from datetime import datetime, timedelta, timezone
from typing import Optional

import config.general as general
from config.settings import settings
from database.connection import get_conn

logger = logging.getLogger(__name__)

_EARTH_RADIUS_KM = 6371.0
_KM_PER_DEG_LAT = 111.32
_MIN_OFFSET_FRACTION = 0.4        # the offset is never near zero


# ---------------------------------------------------------------------------
# Stable fuzzing
# ---------------------------------------------------------------------------

def _key() -> bytes:
    """HMAC key for the per-cell offset: PUBLIC_LOCATION_KEY, else derived from UPLOAD_TOKEN.

    "hex:<digits>" is read as raw key bytes: that is how the derived key is pinned before the upload token is rotated.
    """
    explicit = settings.public_location_key
    if explicit:
        if explicit.startswith("hex:"):
            return bytes.fromhex(explicit[4:].strip())
        return explicit.encode()
    return hmac.new(settings.upload_token.encode(), b"travelnet-public-location-v1", hashlib.sha256).digest()


def _cell(latitude: float, longitude: float, cell_km: float) -> tuple[tuple[int, int], float, float]:
    """The grid cell containing a point: ((row, col), centre_lat, centre_lon). Cells are ~cell_km wide everywhere
    (columns widen toward the poles so they stay roughly square)."""
    lat_h = cell_km / _KM_PER_DEG_LAT
    row = math.floor(latitude / lat_h)
    centre_lat = (row + 0.5) * lat_h
    lon = (longitude + 180) % 360 - 180
    lon_w = cell_km / (_KM_PER_DEG_LAT * max(math.cos(math.radians(centre_lat)), 0.01))
    col = math.floor(lon / lon_w)
    centre_lon = (col + 0.5) * lon_w
    return (row, col), centre_lat, centre_lon


def _offset(cell_id: tuple[int, int], cell_km: float, radius_km: float) -> tuple[float, float]:
    """Fixed (distance_km, bearing_rad) for a cell, from a keyed hash: the same every time, unguessable without the key."""
    digest = hmac.new(_key(), f"{cell_km}:{cell_id[0]}:{cell_id[1]}".encode(), hashlib.sha256).digest()
    u1 = int.from_bytes(digest[:8], "big") / 2**64
    u2 = int.from_bytes(digest[8:16], "big") / 2**64
    return radius_km * (_MIN_OFFSET_FRACTION + (1 - _MIN_OFFSET_FRACTION) * u1), 2 * math.pi * u2


def _move(latitude: float, longitude: float, distance_km: float, bearing: float) -> tuple[float, float]:
    ang = distance_km / _EARTH_RADIUS_KM
    lat, lon = math.radians(latitude), math.radians(longitude)
    new_lat = math.asin(math.sin(lat) * math.cos(ang) + math.cos(lat) * math.sin(ang) * math.cos(bearing))
    new_lon = lon + math.atan2(
        math.sin(bearing) * math.sin(ang) * math.cos(lat),
        math.cos(ang) - math.sin(lat) * math.sin(new_lat),
    )
    return math.degrees(new_lat), (math.degrees(new_lon) + 540) % 360 - 180


def _public_point(latitude: float, longitude: float) -> tuple[tuple[int, int], float, float]:
    """(cell id, public latitude, public longitude) for a real position."""
    cell_km = general.PUBLIC_LOCATION_CELL_KM
    cell_id, c_lat, c_lon = _cell(latitude, longitude, cell_km)
    dist, bearing = _offset(cell_id, cell_km, general.PUBLIC_LOCATION_FUZZ_RADIUS_KM)
    lat, lon = _move(c_lat, c_lon, dist, bearing)
    return cell_id, round(lat, 5), round(lon, 5)


def _fuzz(latitude: float, longitude: float) -> tuple[float, float]:
    """The public (stable) coordinates for a real position."""
    _, lat, lon = _public_point(latitude, longitude)
    return lat, lon


# ---------------------------------------------------------------------------
# Timestamp helpers
# ---------------------------------------------------------------------------

def _parse_ts(ts: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except ValueError:
        parsed = datetime.strptime(ts[:19], "%Y-%m-%d %H:%M:%S")
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _format_ts(ts: str) -> Optional[str]:
    try:
        return _parse_ts(ts).strftime("%Y-%m-%dT%H:%M:%SZ")
    except (ValueError, AttributeError):
        return None


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _cutoff(now: Optional[datetime]) -> datetime:
    """Newest position the public endpoint may use."""
    return (now or datetime.now(timezone.utc)) - timedelta(hours=general.PUBLIC_LOCATION_DELAY_HOURS)


# ---------------------------------------------------------------------------
# DB queries — always returns stable, delayed, coarse coordinates
# ---------------------------------------------------------------------------

def get_latest_location(now: Optional[datetime] = None) -> Optional[dict]:
    """The newest position at least PUBLIC_LOCATION_DELAY_HOURS old, as {latitude, longitude, last_synced}, or None."""
    cutoff = _iso(_cutoff(now))
    try:
        with get_conn(read_only=True) as conn:
            # Query the base tables (indexed) rather than the location_unified view,
            # whose internal ORDER BY forces a full ~500k-row scan on every call.
            # Overland fixes flagged as noise (any tier) are left out; Shortcuts has no noise flags.
            row = conn.execute("""
                SELECT timestamp, latitude, longitude FROM (
                    SELECT * FROM (
                        SELECT o.timestamp, o.latitude, o.longitude
                        FROM location_overland o WHERE o.timestamp <= ? AND NOT EXISTS (SELECT 1 FROM location_noise n WHERE n.overland_id = o.id) ORDER BY o.timestamp DESC LIMIT 1)
                    UNION ALL
                    SELECT * FROM (
                        SELECT timestamp, latitude, longitude
                        FROM location_shortcuts WHERE timestamp <= ? ORDER BY timestamp DESC LIMIT 1)
                )
                ORDER BY timestamp DESC
                LIMIT 1
            """, (cutoff, cutoff)).fetchone()
    except (sqlite3.Error, OSError) as e:
        logger.error(f"Failed to query latest public location: {e}")
        return None

    if row is None:
        return None

    _, latitude, longitude = _public_point(row["latitude"], row["longitude"])
    return {
        "latitude": latitude,
        "longitude": longitude,
        "last_synced": _format_ts(row["timestamp"]),
    }


def get_location_history(since: datetime, now: Optional[datetime] = None) -> list[dict]:
    """Time-ordered public history: delayed, at most PUBLIC_LOCATION_HISTORY_MAX_DAYS back, one point per cell visit."""
    now = now or datetime.now(timezone.utc)
    if since.tzinfo is None:
        since = since.replace(tzinfo=timezone.utc)
    since = max(since, now - timedelta(days=general.PUBLIC_LOCATION_HISTORY_MAX_DAYS))
    since_str, until_str = _iso(since), _iso(_cutoff(now))

    try:
        with get_conn(read_only=True) as conn:
            rows = conn.execute("""
                SELECT timestamp, latitude, longitude FROM (
                    SELECT o.timestamp, o.latitude, o.longitude
                    FROM location_overland o WHERE o.timestamp >= ? AND o.timestamp <= ? AND NOT EXISTS (SELECT 1 FROM location_noise n WHERE n.overland_id = o.id)
                    UNION ALL
                    SELECT timestamp, latitude, longitude
                    FROM location_shortcuts WHERE timestamp >= ? AND timestamp <= ?
                )
                ORDER BY timestamp ASC
            """, (since_str, until_str, since_str, until_str)).fetchall()
    except (sqlite3.Error, OSError) as e:
        logger.error(f"Failed to query public location history: {e}")
        return []

    result: list[dict] = []
    last_cell = None
    for row in rows:
        cell_id, latitude, longitude = _public_point(row["latitude"], row["longitude"])
        if cell_id == last_cell:
            continue            # still in the same cell: no new information
        last_cell = cell_id
        result.append({"latitude": latitude, "longitude": longitude, "timestamp": _format_ts(row["timestamp"])})
    return result
