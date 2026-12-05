"""
ml/photos/trevor_sync.py
~~~~~~~~~~~~~~~~~~~~~~~~
Push photo descriptions to Trevor's index (POST /ingest/photos), like journal entries (database/journal/sync.py).

Only visible photos with an 'ok' description are ever sent (store.for_trevor reads photos_visible). A full reconcile
tells Trevor to drop every other document: it runs nightly and right after a photo is hidden or deleted. Trevor also
re-checks photos_visible on every search, so a hide between reconciles never leaks. Never raises.
"""

from __future__ import annotations

import logging
from typing import Iterable, Optional

import httpx

from config.settings import settings
from database.connection import get_conn
from ml.photos import store

logger = logging.getLogger(__name__)


def push(photos: list[dict], reconcile: bool = False) -> bool:
    if reconcile and not photos:
        # Trevor refuses an empty full set (it protects the index). Its search-time visibility check still hides
        # anything that is no longer visible.
        logger.info("Photo reconcile skipped: no visible descriptions to send")
        return False
    if not settings.trevor_url:
        logger.warning("Photo descriptions not pushed: TREVOR_URL is not set")
        return False
    try:
        resp = httpx.post(f"{settings.trevor_url}/ingest/photos", json={"photos": photos, "reconcile": reconcile},
                          headers={"x-api-key": settings.trevor_api_key}, timeout=300)
        if resp.status_code == 200:
            logger.info("Pushed %d photo description%s to Trevor%s: %s", len(photos), "" if len(photos) == 1 else "s",
                        " (reconcile)" if reconcile else "", resp.json())
            return True
        logger.warning("Trevor photo sync returned %d: %s", resp.status_code, resp.text[:200])
    except Exception as e:
        logger.error("Trevor photo sync failed: %s", e)
    return False


def push_ids(ids: Iterable[int]) -> bool:
    ids = list(ids)
    if not ids:
        return True
    with get_conn(read_only=True) as conn:
        photos = store.for_trevor(conn, ids)
    return push(photos) if photos else True


def reconcile_all() -> Optional[int]:
    """Send the complete visible set. Returns how many were sent, or None when nothing was sent."""
    with get_conn(read_only=True) as conn:
        photos = store.for_trevor(conn)
    return len(photos) if push(photos, reconcile=True) else None


def reconcile_after_change() -> None:
    """Background task for the hide, unhide and delete routes."""
    try:
        reconcile_all()
    except Exception as e:   # never let a sync problem fail a hide or delete
        logger.error("Photo reconcile after a change failed: %s", e)
