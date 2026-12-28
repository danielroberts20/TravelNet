"""
main.py
~~~~~~~
TravelNet API entry point.

Startup order:
  1. configure_logging() + load_overrides() run at module level so that all
     subsequently imported modules inherit the correct log levels and config
     overrides.
  2. The lifespan context manager handles init_db(), departure-backup
     scheduling, and the startup notification — all of which need the
     application to be fully assembled before they run.
"""

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI  # type: ignore
import requests
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded
from starlette.middleware.cors import CORSMiddleware

from config.logging import configure_logging
from config.editable import load_overrides
from config.settings import settings

# Must run before any module that uses logging or reads editable config
configure_logging()
load_overrides()

from config.runtime import initialise as init_app_uptime # records the timestamp the container started

from compute.router import router as compute_router
from database.setup import init_db
from middleware import PublicPathFilterMiddleware, get_rate_limit_key
from notifications import send_notification
from upload.router import router as uploads_router
from database.admin import router as db_router
from metadata.router import router as metadata_router
from public.router import router as public_router
from internal.router import router as internal_router
from device_events.router import router as device_events_router
from banking.webhook_router import router as endute_webhook_router
from spend_notes.router import router as spend_notes_router

logger = logging.getLogger(__name__)

_PLACEHOLDER_TOKENS = {"", "changeme", "your-token-here", "secret", "token"}


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Startup: initialise DB, schedule departure backups, send online notification."""
    if not settings.upload_token or settings.upload_token.lower() in _PLACEHOLDER_TOKENS:
        raise RuntimeError(
            "UPLOAD_TOKEN is not configured or is a placeholder value. "
            "Set a strong token in .env before starting the server."
        )

    init_app_uptime()
    init_db()
    logger.info("Database initialized.")

    from config.general import COUNTRY_DEPARTURE_DATES
    from scheduled_tasks.departure_backup import schedule_departure_backups
    schedule_departure_backups(COUNTRY_DEPARTURE_DATES)

    from compute.logs import start as start_pc_logs
    start_pc_logs()

    send_notification(title="TravelNet", body="✅ Server online", use_prefix=False, time_sensitive=False)

    yield

    send_notification(title="TravelNet", body="❌ Server offline", use_prefix=False, time_sensitive=False)

    try:
        requests.post(
            settings.watchdog_maintenance_url,
            headers={"Authorization": f"Bearer {settings.watchdog_admin_token}"} if settings.watchdog_admin_token else {},
            timeout=5,
        )
    except Exception as exc:
        logger.warning("Watchdog maintenance ping failed: %s", exc)


app = FastAPI(title="TravelNet API", version="1.0.1", lifespan=lifespan)

# --- Rate limiting ---
limiter = Limiter(key_func=get_rate_limit_key)
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

# --- CORS: public endpoint only ---
app.add_middleware(
    CORSMiddleware,
    allow_origins=["https://travelnet.dev", "https://travelnet.pages.dev", "https://www.travelnet.dev"],
    allow_methods=["GET"],
    allow_headers=[],
)

app.add_middleware(PublicPathFilterMiddleware)

@app.get("/health", include_in_schema=False)
async def health() -> dict:
    """Liveness probe for Docker healthchecks and the dashboard.

    Deliberately trivial (no DB, no auth): it answers on the event loop, so a
    wedged or starved process fails it. Not in API_ALLOWED_PATHS, so it is
    not reachable through the public api.travelnet.dev hostname.
    """
    return {"status": "ok"}


app.include_router(compute_router, prefix="/compute")
app.include_router(uploads_router, prefix="/upload")
app.include_router(db_router, prefix="/database")
app.include_router(metadata_router, prefix="/metadata")
app.include_router(public_router, prefix="/public")
app.include_router(internal_router, prefix="/internal")
app.include_router(device_events_router, prefix="/v1/device-events")
app.include_router(endute_webhook_router, prefix="/v1/webhooks/endute")
app.include_router(spend_notes_router, prefix="/v1/spend-notes")
