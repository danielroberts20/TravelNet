"""
middleware.py
~~~~~~~~~~~~~
Custom ASGI middleware for the TravelNet API.

PublicPathFilterMiddleware enforces hostname-based path allowlists:

  - public.travelnet.dev: only paths in PUBLIC_ALLOWED_PREFIXES pass.
  - api.travelnet.dev: only paths in API_ALLOWED_PREFIXES pass.
    Entries ending in "/" are prefix-matched; others are exact-matched.

Requests via any other hostname (Tailscale, localhost) are unaffected.
"""

import logging
import threading
import time

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse

from config.general import API_ALLOWED_PATHS_NARROW, API_ALLOWED_PREFIXES, PUBLIC_ALLOWED_PREFIXES

logger = logging.getLogger(__name__)

# Internet requests the narrow allowlist would refuse are logged once per path per hour (plan NARROW_TOKENS.md).
NARROW_LOG_INTERVAL_S = 3600
_narrow_logged: dict[str, float] = {}
_narrow_lock = threading.Lock()


def _note_outside_narrow(method: str, path: str) -> None:
    if path in API_ALLOWED_PATHS_NARROW:
        return
    now = time.monotonic()
    with _narrow_lock:
        last = _narrow_logged.get(path)
        if last is not None and now - last < NARROW_LOG_INTERVAL_S:
            return
        _narrow_logged[path] = now
    logger.info("token-switch: internet request %s %s is outside the narrow allowlist and will be refused after phase 6",
                method, path)


def _api_path_allowed(path: str) -> bool:
    for entry in API_ALLOWED_PREFIXES:
        if entry.endswith("/"):
            if path.startswith(entry):
                return True
        else:
            if path == entry:
                return True
    return False


def get_rate_limit_key(request: Request) -> str:
    """Rate-limit key: prefer CF-Connecting-IP (real client behind Cloudflare), fall back to socket IP."""
    cf_ip = request.headers.get("CF-Connecting-IP")
    if cf_ip:
        return cf_ip
    return request.client.host if request.client else "unknown"


class PublicPathFilterMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request, call_next):
        host = request.headers.get("host", "")
        if "public.travelnet.dev" in host:
            if not any(request.url.path.startswith(p) for p in PUBLIC_ALLOWED_PREFIXES):
                return JSONResponse({"detail": "Forbidden"}, status_code=403)
        elif "api.travelnet.dev" in host:
            if not _api_path_allowed(request.url.path):
                return JSONResponse({"detail": "Forbidden"}, status_code=403)
            _note_outside_narrow(request.method, request.url.path)
        return await call_next(request)
