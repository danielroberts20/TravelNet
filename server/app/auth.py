"""
auth.py
~~~~~~~
FastAPI dependency functions for bearer-token authentication.

Tokens used (plan: docs plans/NARROW_TOKENS.md):
  - UPLOAD_TOKEN      — the owner token. Only the Dashboard holds it. Opens every route below except the admin routes
  - ADMIN_TOKEN       — destructive admin routes only (table reset, prune, restore); no Shortcut carries it
  - PHONE_TOKEN       — the iOS Shortcuts (read from Data Jar): the phone's upload routes only
  - HEALTH_TOKEN      — Health Auto Export's automations: the three health upload routes only
  - WATCHDOG_TOKEN    — the Watchdog: its heartbeat and its two status reads
  - TREVOR_API_KEY    — Trevor (the same secret TravelNet sends to Trevor): journal import, PC wake and shutdown
  - COMPUTE_API_TOKEN — the GPU PC: the compute routes
  - OVERLAND_TOKEN    — the Overland GPS app endpoints

Every narrow guard also accepts the owner token, so the Dashboard keeps working on every route. When the owner token
arrives on a narrow route from somewhere other than the Dashboard, a "token-switch" line is logged (once per route per
hour) so callers still on the old shared value can be found before it is rotated. Tokens are never logged.

All comparisons are constant-time. A narrow token that is not set never matches anything (fail closed).

Usage:
    from fastapi import Depends
    from auth import require_upload_token

    @router.get("/endpoint", dependencies=[Depends(require_upload_token)])
    async def endpoint(): ...
"""

import hmac
import logging
import socket
import threading
import time

from fastapi import HTTPException, Header, Request, status  # type: ignore

from config.settings import settings

logger = logging.getLogger(__name__)

# How often the same narrow route may log an owner-token use.
SWITCH_LOG_INTERVAL_S = 3600
_switch_logged: dict[tuple[str, str], float] = {}
_switch_lock = threading.Lock()
_names: dict[str, str] = {}


def _bearer_matches(authorization: str | None, token) -> bool:
    if not isinstance(token, str) or not token or not authorization:
        return False
    return hmac.compare_digest(authorization.encode(), f"Bearer {token}".encode())


def _unauthorized() -> HTTPException:
    return HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Unauthorized")


def _caller(request: Request | None) -> str:
    """How a request arrived, for the switch-over log: through Cloudflare, or from an address (with its Docker name)."""
    if request is None:
        return "unknown"
    if request.headers.get("cf-connecting-ip") or "travelnet.dev" in request.headers.get("host", ""):
        return "internet (Cloudflare)"
    ip = request.client.host if request.client else ""
    if not ip:
        return "unknown"
    if ip not in _names:
        try:
            # Containers on the compose network resolve to their service name, e.g. "trevor.<network>".
            _names[ip] = socket.gethostbyaddr(ip)[0].split(".")[0]
        except (OSError, UnicodeError):
            _names[ip] = ""
    return f"{ip} ({_names[ip]})" if _names[ip] else ip


def _is_dashboard(request: Request | None) -> bool:
    return "dashboard" in _caller(request)


def _note_owner_token(kind: str, request: Request | None) -> None:
    """Log that the owner token was used on a narrow route, at most once per route per hour, never the token."""
    if _is_dashboard(request):
        return
    path = request.url.path if request is not None else "?"
    key = (kind, path)
    now = time.monotonic()
    with _switch_lock:
        last = _switch_logged.get(key)
        if last is not None and now - last < SWITCH_LOG_INTERVAL_S:
            return
        _switch_logged[key] = now
    logger.info("token-switch: owner token used on a %s route %s %s from %s; that caller should move to its own token",
                kind, request.method if request is not None else "", path, _caller(request))


def _require(kind: str, authorization: str | None, request: Request | None, *narrow) -> None:
    """Accept any of the narrow tokens, or the owner token (logged for the switch-over); otherwise 401."""
    if any(_bearer_matches(authorization, t) for t in narrow):
        return
    if _bearer_matches(authorization, settings.upload_token):
        _note_owner_token(kind, request)
        return
    if not settings.upload_token and not any(isinstance(t, str) and t for t in narrow):
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                            detail="Server misconfiguration: no token is set for this route")
    raise _unauthorized()


def require_upload_token(authorization: str = Header(None)) -> None:
    """FastAPI dependency: the owner token (UPLOAD_TOKEN) only.

    Raises HTTP 500 if UPLOAD_TOKEN is not configured (misconfigured deployment).
    Raises HTTP 401 if the Authorization header is absent or does not match 'Bearer <UPLOAD_TOKEN>'.
    """
    if not settings.upload_token:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Server misconfiguration: UPLOAD_TOKEN is not set",
        )
    if not _bearer_matches(authorization, settings.upload_token):
        raise _unauthorized()


def require_phone_token(request: Request, authorization: str = Header(None)) -> None:
    """The iOS Shortcuts' upload routes: PHONE_TOKEN, or the owner token."""
    _require("phone", authorization, request, settings.phone_token)


def require_health_token(request: Request, authorization: str = Header(None)) -> None:
    """Health Auto Export's three upload routes: HEALTH_TOKEN, or the owner token."""
    _require("health", authorization, request, settings.health_token)


def require_watchdog_read(request: Request, authorization: str = Header(None)) -> None:
    """The Watchdog's two status reads: WATCHDOG_TOKEN (the secret its heartbeat already uses), or the owner token."""
    _require("watchdog", authorization, request, settings.watchdog_token)


def require_trevor_token(request: Request, authorization: str = Header(None)) -> None:
    """Trevor's journal import: TREVOR_API_KEY (the secret TravelNet already sends to Trevor), or the owner token."""
    _require("trevor", authorization, request, settings.trevor_api_key)


def require_wake_token(request: Request, authorization: str = Header(None)) -> None:
    """PC wake and shutdown: the PC's COMPUTE_API_TOKEN, Trevor's TREVOR_API_KEY, or the owner token."""
    _require("wake", authorization, request, settings.compute_api_token, settings.trevor_api_key)


def require_admin_token(authorization: str = Header(None)) -> None:
    """FastAPI dependency: enforce the ADMIN_TOKEN bearer check on destructive routes.

    Fails closed: with no ADMIN_TOKEN configured the routes are disabled (HTTP 503), never open. The upload token
    is deliberately not accepted here. The comparison is constant-time.
    """
    if not settings.admin_token:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Admin routes are disabled: ADMIN_TOKEN is not set",
        )
    expected = f"Bearer {settings.admin_token}"
    if not authorization or not hmac.compare_digest(authorization.encode(), expected.encode()):
        raise _unauthorized()


def require_compute_or_upload_token(authorization: str = Header(None)) -> None:
    """FastAPI dependency for the compute routes: the PC's narrow COMPUTE_API_TOKEN, or the upload token."""
    if not settings.upload_token and not settings.compute_api_token:
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                            detail="Server misconfiguration: no token is set")
    if _bearer_matches(authorization, settings.compute_api_token) or _bearer_matches(authorization, settings.upload_token):
        return
    raise _unauthorized()


def require_compute_token(authorization: str = Header(None)) -> None:
    """FastAPI dependency for routes only the PC calls (the power guard's heartbeat). Disabled until the token is set."""
    if not settings.compute_api_token:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                            detail="COMPUTE_API_TOKEN is not set")
    if not _bearer_matches(authorization, settings.compute_api_token):
        raise _unauthorized()


def require_watchdog_token(authorization: str = Header(None)) -> None:
    """The Watchdog's heartbeat. Fails closed: without WATCHDOG_TOKEN every request is refused (it used to allow all)."""
    if not settings.watchdog_token:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="WATCHDOG_TOKEN is not set")
    if not _bearer_matches(authorization, settings.watchdog_token):
        raise _unauthorized()


def verify_overland_token(authorization: str = Header(...)) -> None:
    """FastAPI dependency: enforce the OVERLAND_TOKEN bearer check.

    Used exclusively on Overland GPS app endpoints.  Raises HTTP 401 if the
    Authorization header is missing or does not match the expected token.
    """
    scheme, _, token = (authorization or "").partition(" ")
    expected = settings.overland_token or ""
    # Fail closed on an empty OVERLAND_TOKEN (an empty bearer would otherwise match); compare in constant time.
    if scheme.lower() != "bearer" or not expected or not hmac.compare_digest(token.encode(), expected.encode()):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing bearer token",
        )
