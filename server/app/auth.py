"""
auth.py
~~~~~~~
FastAPI dependency functions for bearer-token authentication.

Tokens used:
  - ADMIN_TOKEN   — destructive admin routes only (table reset); no Shortcut carries it
  - UPLOAD_TOKEN  — general API token for most protected endpoints
  - OVERLAND_TOKEN — dedicated token for the Overland GPS app endpoints

Both are sourced from config/settings.py (i.e. the .env file).

Usage:
    from fastapi import Depends
    from auth import require_upload_token, verify_overland_token

    # Via decorator (no extra parameter in handler):
    @router.get("/endpoint", dependencies=[Depends(require_upload_token)])
    async def endpoint(): ...

    # Via signature (access token value inside handler):
    async def endpoint(_: None = Depends(require_upload_token)): ...
"""

import hmac

from fastapi import HTTPException, Header, status  # type: ignore

from config.settings import settings


def require_upload_token(authorization: str = Header(None)) -> None:
    """FastAPI dependency: enforce the UPLOAD_TOKEN bearer check.

    Raises HTTP 500 if UPLOAD_TOKEN is not configured (misconfigured deployment).
    Raises HTTP 401 if the Authorization header is absent or does not match
    'Bearer <UPLOAD_TOKEN>'.
    """
    if not settings.upload_token:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Server misconfiguration: UPLOAD_TOKEN is not set",
        )
    if not _bearer_matches(authorization, settings.upload_token):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Unauthorized",
        )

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
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Unauthorized",
        )


def _bearer_matches(authorization: str | None, token: str | None) -> bool:
    if not token or not authorization:
        return False
    return hmac.compare_digest(authorization.encode(), f"Bearer {token}".encode())


def require_compute_or_upload_token(authorization: str = Header(None)) -> None:
    """FastAPI dependency for the compute routes: the PC's narrow COMPUTE_API_TOKEN, or the upload token."""
    if not settings.upload_token and not settings.compute_api_token:
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                            detail="Server misconfiguration: no token is set")
    if _bearer_matches(authorization, settings.compute_api_token) or _bearer_matches(authorization, settings.upload_token):
        return
    raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Unauthorized")


def require_compute_token(authorization: str = Header(None)) -> None:
    """FastAPI dependency for routes only the PC calls (the power guard's heartbeat). Disabled until the token is set."""
    if not settings.compute_api_token:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                            detail="COMPUTE_API_TOKEN is not set")
    if not _bearer_matches(authorization, settings.compute_api_token):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Unauthorized")


def require_watchdog_token(authorization: str = Header(None)) -> None:
    """The Watchdog's heartbeat. Fails closed: without WATCHDOG_TOKEN every request is refused (it used to allow all)."""
    if not settings.watchdog_token:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="WATCHDOG_TOKEN is not set")
    if not _bearer_matches(authorization, settings.watchdog_token):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Unauthorized")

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
