"""
public/router.py
~~~~~~~~~~~~~~~~
Public-facing read-only stats endpoint.

- No auth required (data is non-sensitive counts only)
- Rate limited via slowapi
- CORS handled in main.py scoped to this prefix
"""

import logging
import threading
import time
from datetime import datetime, timezone
from typing import Callable, Optional

from fastapi import APIRouter, HTTPException, Query, Request  # type: ignore
from slowapi import Limiter  # type: ignore

from middleware import get_rate_limit_key

from public.stats import build_public_stats
from public.widget import build_widget_data
from public.location import get_latest_location, get_location_history

logger = logging.getLogger(__name__)

# Behind cloudflared every socket peer is 127.0.0.1, so key on the real client (CF-Connecting-IP) instead.
limiter = Limiter(key_func=get_rate_limit_key)
router = APIRouter()

# Tiny TTL cache so repeated /public/location requests (and abusive ones) do not each hit the database.
_CACHE_TTL_S = 60
_CACHE_MAX = 32
_cache: dict[str, tuple[float, object]] = {}
_cache_lock = threading.Lock()


def _cached(key: str, compute: Callable[[], object]):
    now = time.monotonic()
    with _cache_lock:
        hit = _cache.get(key)
        if hit and hit[0] > now:
            return hit[1]
    value = compute()
    with _cache_lock:
        if len(_cache) >= _CACHE_MAX:
            _cache.pop(min(_cache, key=lambda k: _cache[k][0]), None)
        _cache[key] = (now + _CACHE_TTL_S, value)
    return value


@router.get("/stats")
@limiter.limit("30/minute")
def public_stats(request: Request):
    """
    Returns sanitised trip statistics for the public demo site.
    Contains counts and city-level metadata only — no raw location data.
    """
    return build_public_stats()

@router.get("/widget")
@limiter.limit("30/minute")
def public_widget(request: Request):
    """
    Public widget endpoint for the Scriptable iOS home screen widget.
    No auth. Returns system health and current trip context.
    """
    return build_widget_data()


@router.get("/location")
@limiter.limit("30/minute")
def public_location(request: Request, since: Optional[str] = Query(None)):
    """
    Coarse, stable location for external consumers (e.g. Constellation's
    "how far apart are we" stat). No auth. Coordinates are snapped to a grid
    cell plus a fixed per-cell offset — never raw, and the same on every call —
    from positions at least PUBLIC_LOCATION_DELAY_HOURS old. No other metadata.

    Without `since`: that point as {latitude, longitude, last_synced}.
    With `since` (ISO date or datetime, at most PUBLIC_LOCATION_HISTORY_MAX_DAYS
    back): one point per cell visit, as {latitude, longitude, timestamp}.
    """
    if since is not None:
        try:
            since_dt = datetime.fromisoformat(since)
        except ValueError:
            raise HTTPException(status_code=400, detail="Invalid 'since' — expected ISO date or datetime")
        if since_dt.tzinfo is None:
            since_dt = since_dt.replace(tzinfo=timezone.utc)
        return _cached(f"history:{since_dt.date().isoformat()}", lambda: get_location_history(since_dt))

    location = _cached("latest", get_latest_location)
    if location is None:
        raise HTTPException(status_code=404, detail="No location data available")
    return location

