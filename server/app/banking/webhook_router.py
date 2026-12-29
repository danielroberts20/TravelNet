"""
banking/webhook_router.py
~~~~~~~~~~~~~~~~~~~~~~~~~
POST /v1/webhooks/endute: Endute's signed webhook. See banking/webhook.py for the rules.

  - 404 when ENDUTE_WEBHOOK_SECRET is unset (the route is off); 401 for a bad or stale signature; 413 for a body over
    64 KiB; 400 for a body that is not a JSON object.
  - Otherwise 200 at once. A new-transactions event starts one background sync of that account (debounced), so the data
    arrives through the same code as the hourly run. Nothing in the body is stored.
"""
from __future__ import annotations

import json
import logging
from datetime import datetime, timezone

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Request  # type: ignore

from banking import webhook
from config.settings import settings

logger = logging.getLogger(__name__)
router = APIRouter()

MAX_BODY_BYTES = 64 * 1024


def _sync_endute_account(external_id: str) -> None:
    from banking.registry import configured_providers
    from banking.sync import sync_account
    from database.connection import get_conn
    from scheduled_tasks import refresh_spend

    provider = configured_providers().get("endute")
    if provider is None:
        return
    conn = get_conn()
    try:
        row = conn.execute(
            "SELECT * FROM bank_accounts WHERE provider = 'endute' AND external_id = ? AND mode IN ('shadow', 'live')",
            (external_id,),
        ).fetchone()
        if row is None:
            logger.info("endute webhook: no active account for the event")
            return
        if webhook.debounced(external_id):
            logger.info("endute webhook: account %s synced within the last minute; skipped", row["id"])
            return
        before = refresh_spend.mark() if row["mode"] == "live" else None
        result = sync_account(conn, provider, dict(row), datetime.now(timezone.utc).date())
        conn.commit()
        if row["mode"] == "live" and getattr(result, "written", 0):
            refresh_spend.refresh(before)       # the hourly run only looks at rows it added itself
        logger.info("endute webhook: synced account %s (%d written)", row["id"], getattr(result, "written", 0))
    except Exception:
        logger.exception("endute webhook: sync failed (the hourly run will retry)")
    finally:
        conn.close()


def _notify(title: str, body: str) -> None:
    from notifications import send_notification
    try:
        send_notification(title=title, body=body, time_sensitive=False)
    except Exception:
        logger.exception("endute webhook: notification failed")


async def verify_endute_signature(request: Request) -> None:
    """The route's guard (named verify_* so the route-guard test sees it): 404 when off, 413 when too big, 401 when the
    signature is bad or stale."""
    secret = settings.endute_webhook_secret
    if not secret:
        raise HTTPException(status_code=404)
    raw = await request.body()
    if len(raw) > MAX_BODY_BYTES:
        raise HTTPException(status_code=413)
    if not webhook.verify(raw, request.headers, secret):
        raise HTTPException(status_code=401, detail="bad signature")


@router.post("", dependencies=[Depends(verify_endute_signature)])
async def endute_webhook(request: Request, background: BackgroundTasks) -> dict:
    raw = await request.body()
    try:
        event = json.loads(raw)
    except ValueError:
        raise HTTPException(status_code=400)
    if not isinstance(event, dict):
        raise HTTPException(status_code=400)
    event_id = request.headers.get("Endute-Webhook-Id") or str(event.get("id") or "")
    if event_id and webhook.already_seen(event_id):
        return {"ok": True, "duplicate": True}
    action = webhook.handle(event)
    logger.info("endute webhook: %s -> %s", action.detail or event.get("type"), action.kind)
    if action.kind == "sync":
        for account_id in action.account_ids:
            background.add_task(_sync_endute_account, account_id)
    elif action.kind == "notify":
        background.add_task(_notify, action.title, action.body)
    return {"ok": True}
