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
    if not authorization or authorization != f"Bearer {settings.upload_token}":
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


def require_watchdog_token(authorization: str = Header(...)) -> None:
    if settings.watchdog_token:
        if not authorization or authorization != f"Bearer {settings.watchdog_token}":
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Unauthorized",
            )

def verify_overland_token(authorization: str = Header(...)) -> None:
    """FastAPI dependency: enforce the OVERLAND_TOKEN bearer check.

    Used exclusively on Overland GPS app endpoints.  Raises HTTP 401 if the
    Authorization header is missing or does not match the expected token.
    """
    scheme, _, token = authorization.partition(" ")
    if scheme.lower() != "bearer" or token != settings.overland_token:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing bearer token",
        )
