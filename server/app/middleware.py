"""
middleware.py
~~~~~~~~~~~~~
Custom ASGI middleware for the TravelNet API.

PublicPathFilterMiddleware enforces hostname-based path allowlists:

  - public.travelnet.dev: only paths in PUBLIC_ALLOWED_PREFIXES pass.
  - api.travelnet.dev: only the exact paths in API_ALLOWED_PATHS pass (one trailing slash tolerated).

Requests via any other hostname (Tailscale, localhost) are unaffected.

Refused requests are logged ("refused:" lines): a 401 from any token check as a warning, a 403 from the host filter as
info. Each (status, method, path, caller) is logged at most once per REFUSAL_LOG_INTERVAL_S, and at most
REFUSAL_LOG_BUDGET lines per hour in all, so a scanner cannot flood the log; the count it suppressed is logged when the
next hour starts. Tokens are never logged; only whether an Authorization header was sent.
"""

import logging
import threading
import time

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse

from config.general import API_ALLOWED_PATHS, PUBLIC_ALLOWED_PREFIXES

logger = logging.getLogger(__name__)

REFUSAL_LOG_INTERVAL_S = 600
REFUSAL_LOG_BUDGET = 100          # lines per hour, all refusals together
_refusal_logged: dict[tuple, float] = {}
_refusal_window = {"start": 0.0, "used": 0, "suppressed": 0}
_refusal_lock = threading.Lock()


def _log_refusal(request: Request, status_code: int, why: str) -> None:
    from auth import _caller  # local import: auth pulls in settings
    caller = _caller(request)
    key = (status_code, request.method, request.url.path, caller)
    now = time.monotonic()
    with _refusal_lock:
        if now - _refusal_window["start"] >= 3600:
            if _refusal_window["suppressed"]:
                logger.warning("refused: %d more refusal(s) not logged in the last hour (log budget)",
                               _refusal_window["suppressed"])
            _refusal_window.update(start=now, used=0, suppressed=0)
            if len(_refusal_logged) > 5000:
                _refusal_logged.clear()
        last = _refusal_logged.get(key)
        if last is not None and now - last < REFUSAL_LOG_INTERVAL_S:
            return
        if _refusal_window["used"] >= REFUSAL_LOG_BUDGET:
            _refusal_window["suppressed"] += 1
            return
        _refusal_window["used"] += 1
        _refusal_logged[key] = now
    level = logging.WARNING if status_code == 401 else logging.INFO
    logger.log(level, "refused: %d %s %s from %s (%s)", status_code, request.method, request.url.path, caller, why)

def _api_path_allowed(path: str) -> bool:
    if path != "/" and path.endswith("/"):
        path = path[:-1]
    return path in API_ALLOWED_PATHS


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
                _log_refusal(request, 403, "not on the public host's allowlist")
                return JSONResponse({"detail": "Forbidden"}, status_code=403)
        elif "api.travelnet.dev" in host:
            if not _api_path_allowed(request.url.path):
                _log_refusal(request, 403, "not on the internet allowlist")
                return JSONResponse({"detail": "Forbidden"}, status_code=403)
        response = await call_next(request)
        if response.status_code == 401:
            sent = request.headers.get("authorization")
            _log_refusal(request, 401, "wrong token" if sent else "no token sent")
        return response
