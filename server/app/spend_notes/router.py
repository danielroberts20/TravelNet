"""
spend_notes/router.py
~~~~~~~~~~~~~~~~~~~~~
POST /v1/spend-notes: the iOS Shortcut sends what Dan bought, when a bank spend notification arrives.

  - Auth: the shared iOS Shortcuts token (PHONE_TOKEN, or the owner token, as on the other Shortcut routes), or a device
    token with scope 'spend-notes:write' (`scripts.device_token issue --scope spend-notes:write`, for the native app).
    A device-events token does not open this route.
  - Body (JSON): {"bank": "commbank", "description": "...", "noted_at": "<ISO 8601>", "notification_title": "...",
    "notification_text": "..."}. `notification_body` is accepted as an alias of `notification_text`. Only `bank` and
    `description` are required: a missing or unreadable `noted_at` falls back to the server's receive time.
  - The server parses the amount, currency and merchant from the raw text. If it cannot (a bank format not known yet) the
    note is still stored, parse_status 'unparsed'. Nothing is dropped.
  - Reply 200 {"id", "stored", "parse_status"}; a resend of the same note is 200 with stored false.

Nothing is logged but the token id, the bank and the parse status; never the note text.
"""
from __future__ import annotations

import hashlib
import json
import logging
import re
import sqlite3
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, Header, HTTPException, Request  # type: ignore
from fastapi.concurrency import run_in_threadpool  # type: ignore
from slowapi import Limiter  # type: ignore

import config.general as cfg
from database.connection import get_conn
from auth import require_phone_token
from database.device_events.tokens import SPEND_NOTES_SCOPE
from database.spend_notes.table import SpendNote, insert_note
from device_events.router import require_device_token
from middleware import get_rate_limit_key
from spend_notes.match import match_pending
from spend_notes.parse import parse_notification

logger = logging.getLogger(__name__)
limiter = Limiter(key_func=get_rate_limit_key)
router = APIRouter()

_BANK_RE = re.compile(r"^[a-z0-9_-]{1,32}$")
MAX_DESCRIPTION, MAX_TEXT = 1000, 4000


def require_spend_caller(request: Request, authorization: str = Header(None)) -> str:
    """Who is posting: "phone" for the shared Shortcuts token (PHONE_TOKEN, or the owner token, like the other Shortcut
    routes), else the token id of a device token with scope spend-notes:write (the future native app). Otherwise 401."""
    try:
        require_phone_token(request, authorization)
        return "phone"
    except HTTPException as e:
        if e.status_code != 401:
            raise
    token = require_device_token(authorization)
    if token.scope != SPEND_NOTES_SCOPE:
        raise HTTPException(status_code=401, detail="Unauthorized")
    return token.token_id


def _utc(value) -> str | None:
    """A UTC ISO string with Z, or None when `value` is not a readable ISO 8601 time. A time with no zone is the
    server's problem to guess, so it is treated as UTC (the Shortcut should send an offset)."""
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _text(obj: dict, *keys: str, limit: int) -> str | None:
    for k in keys:
        v = obj.get(k)
        if isinstance(v, str) and v.strip():
            return v.strip()[:limit]
    return None


@router.post("")
@limiter.limit(lambda: cfg.SPEND_NOTES_RATE_LIMIT)
async def post_spend_note(request: Request, caller: str = Depends(require_spend_caller)):
    body = await request.body()
    if len(body) > int(cfg.SPEND_NOTES_MAX_BYTES):
        raise HTTPException(status_code=413, detail="body too large")
    try:
        obj = json.loads(body)
    except (ValueError, UnicodeDecodeError):
        raise HTTPException(status_code=400, detail="the body is not valid JSON")
    if not isinstance(obj, dict):
        raise HTTPException(status_code=400, detail="the body must be a JSON object")

    bank = (_text(obj, "bank", limit=32) or "").lower()
    description = _text(obj, "description", limit=MAX_DESCRIPTION)
    if not _BANK_RE.match(bank):
        raise HTTPException(status_code=422, detail="bank is required: 1 to 32 letters, digits, - or _")
    if not description:
        raise HTTPException(status_code=422, detail="description is required")
    title = _text(obj, "notification_title", limit=300)
    text = _text(obj, "notification_text", "notification_body", limit=MAX_TEXT)

    received = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    noted_at = _utc(obj.get("noted_at")) or received
    parsed = parse_notification(bank, title or "", text or "")
    note_id = hashlib.sha256("\x1f".join([bank, noted_at, title or "", text or "", description]).encode()).hexdigest()
    note = SpendNote(note_id, caller, bank, noted_at, received, description, title, text, parsed.status,
                     parsed.amount, parsed.currency, parsed.merchant, parsed.direction)

    def write() -> bool:
        with get_conn() as conn:
            stored_now = insert_note(conn, note)
            try:
                match_pending(conn)       # the transaction may already be there; a failure must not lose the note
            except Exception:
                logger.exception("spend-notes: matching failed")
            return stored_now

    try:
        stored = await run_in_threadpool(write)
    except sqlite3.Error:
        logger.exception("spend-notes: database write failed (caller %s)", caller)
        raise HTTPException(status_code=503, detail="Temporarily unavailable", headers={"Retry-After": "30"})
    logger.info("spend-notes: caller=%s bank=%s parse=%s stored=%s", caller, bank, parsed.status, stored)
    return {"id": note_id, "stored": stored, "parse_status": parsed.status}
