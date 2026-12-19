"""
device_events/router.py
~~~~~~~~~~~~~~~~~~~~~~~
POST /v1/device-events: the iOS/watch app uploads batches of battery samples and heartbeats.

  - Auth: a per-device, write-only token (database/device_events/tokens.py), `Authorization: Bearer tnd_...`. The owner
    token does not open this route. A missing, unknown or revoked token is 401.
  - Body: {"schemaVersion": 1, "sentAt": <optional>, "items": [{"type", "id", "createdAt", "payload"}, ...]}.
    At most DEVICE_EVENTS_MAX_ITEMS items and DEVICE_EVENTS_MAX_BYTES bytes, else 413 and nothing is stored.
  - Reply 200 with per-item results: `accepted` (ids stored now, or stored earlier: a resend is not an error) and
    `rejected` (ids with a permanent reason: the app should drop them). Anything else (401, 413, 429, 5xx) is about the
    whole request. 5xx and 429 are transient: resend the same batch.
  - Unlike the other ingest routes, the write is done before the reply (not in a background task) because the reply
    tells the app which items it may delete from its outbox. A batch is at most 200 rows in one transaction.
  - A token may upload only for the device ids it was issued with (normally the phone and its watch); an item for any
    other deviceID is rejected with `device_not_allowed`.
  - Each item is stored with INSERT OR IGNORE keyed on its id, plus the server's receipt time and a clock-skew flag.

Nothing is logged but counts and the token's id; never a token or a payload.
"""
from __future__ import annotations

import json
import logging
import sqlite3
from datetime import datetime, timezone
from typing import Optional

from fastapi import APIRouter, Depends, Header, HTTPException, Request  # type: ignore
from fastapi.concurrency import run_in_threadpool  # type: ignore
from fastapi.responses import JSONResponse  # type: ignore
from slowapi import Limiter  # type: ignore

import config.general as cfg
from database.connection import get_conn
from database.device_events import table as raw
from database.device_events.tokens import DEVICE_EVENTS_SCOPE, DeviceToken, verify_token
from device_events.schema import (BatchError, ParsedItem, Rejection, fmt_utc, parse_batch_header, parse_item)
from middleware import get_rate_limit_key

logger = logging.getLogger(__name__)

# Behind Cloudflare every socket peer is the tunnel, so key on the real client (CF-Connecting-IP).
limiter = Limiter(key_func=get_rate_limit_key)
router = APIRouter()


def require_device_token(authorization: str = Header(None)) -> DeviceToken:
    """The caller's live device token, or 401. Also records last_seen_at (at most once a minute per token)."""
    scheme, _, presented = (authorization or "").partition(" ")
    if scheme.lower() != "bearer" or not presented.strip():
        raise HTTPException(status_code=401, detail="Unauthorized")
    try:
        with get_conn() as conn:
            token = verify_token(conn, presented.strip())
    except sqlite3.Error:
        logger.exception("device-events: token lookup failed")
        raise HTTPException(status_code=503, detail="Temporarily unavailable", headers={"Retry-After": "30"})
    if token is None:
        raise HTTPException(status_code=401, detail="Unauthorized")
    return token


def require_device_events_token(token: DeviceToken = Depends(require_device_token)) -> DeviceToken:
    if token.scope != DEVICE_EVENTS_SCOPE:
        raise HTTPException(status_code=401, detail="Unauthorized")
    return token


async def _read_limited(request: Request, limit: int) -> bytes:
    declared = request.headers.get("content-length")
    if declared and declared.isdigit() and int(declared) > limit:
        raise BatchError(413, "body_too_large", f"the body may be at most {limit} bytes; split the batch", maxBytes=limit)
    buf = bytearray()
    async for chunk in request.stream():
        buf.extend(chunk)
        if len(buf) > limit:
            raise BatchError(413, "body_too_large", f"the body may be at most {limit} bytes; split the batch", maxBytes=limit)
    return bytes(buf)


def store_items(conn: sqlite3.Connection, parsed: list[ParsedItem]) -> tuple[list[ParsedItem], list[tuple[ParsedItem, Rejection]], int]:
    """Write the items on `conn`. Returns (accepted, rejected_by_storage, duplicates).

    INSERT OR IGNORE also swallows NOT NULL and CHECK failures, so a row that was not inserted is checked: if its id is
    on file it was a resend (accepted again), otherwise storage refused it (rejected, and logged: validation missed it).
    """
    accepted, refused, duplicates = [], [], 0
    for item in parsed:
        if item.kind == "battery":
            inserted, table_name = raw.insert_battery(conn, item.record), "device_battery_samples"
        else:
            inserted, table_name = raw.insert_heartbeat(conn, item.record), "device_heartbeats"
        if inserted:
            accepted.append(item)
        elif conn.execute(f"SELECT 1 FROM {table_name} WHERE id = ?", (item.record.id,)).fetchone():
            accepted.append(item)
            duplicates += 1
        else:
            logger.error("device-events: storage refused a validated %s item (index %d)", item.kind, item.index)
            refused.append((item, Rejection("storage_refused", "the server could not store this item")))
    return accepted, refused, duplicates


def _rejection_json(index: int, raw_id, r: Rejection) -> dict:
    out = {"index": index, "id": raw_id if isinstance(raw_id, str) else None, "reason": r.reason, "detail": r.detail}
    if r.field:
        out["field"] = r.field
    return out


def _error(e: BatchError) -> JSONResponse:
    headers = {"Retry-After": "30"} if e.status in (429, 503) else None
    return JSONResponse({"error": e.code, "detail": e.detail, **e.extra}, status_code=e.status, headers=headers)


@router.post("")
@limiter.limit(lambda: cfg.DEVICE_EVENTS_RATE_LIMIT)
async def post_device_events(request: Request, token: DeviceToken = Depends(require_device_events_token)):
    try:
        body = await _read_limited(request, int(cfg.DEVICE_EVENTS_MAX_BYTES))
        try:
            obj = json.loads(body)
        except (ValueError, UnicodeDecodeError):
            raise BatchError(400, "invalid_json", "the body is not valid JSON")
        items, sent_at = parse_batch_header(obj, max_items=int(cfg.DEVICE_EVENTS_MAX_ITEMS))

        received = datetime.now(timezone.utc)
        batch_skew = (sent_at - received).total_seconds() if sent_at else None     # device clock minus ours
        tolerance = float(cfg.DEVICE_CLOCK_SKEW_SECONDS)

        parsed: list[ParsedItem] = []
        rejected: list[dict] = []
        seen: set[str] = set()
        for i, raw_item in enumerate(items):
            try:
                p = parse_item(i, raw_item, received=received, token_id=token.token_id,
                               batch_skew=batch_skew, skew_tolerance_s=tolerance)
            except Rejection as r:
                rejected.append(_rejection_json(i, raw_item.get("id") if isinstance(raw_item, dict) else None, r))
                continue
            if p.record.device_id not in token.allowed_device_ids:
                rejected.append(_rejection_json(i, p.raw_id, Rejection(
                    "device_not_allowed", "this token may not upload for that device id", "payload.deviceID")))
                continue
            if p.record.id in seen:          # the same id twice in one batch: store once, report it accepted
                continue
            seen.add(p.record.id)
            parsed.append(p)

        def write():
            with get_conn() as conn:
                return store_items(conn, parsed)

        try:
            accepted, refused, duplicates = await run_in_threadpool(write)
        except sqlite3.Error:
            logger.exception("device-events: database write failed (token %s)", token.token_id)
            raise BatchError(503, "database_unavailable", "could not store the batch; resend it")
        for item, r in refused:
            rejected.append(_rejection_json(item.index, item.raw_id, r))
        rejected.sort(key=lambda r: r["index"])

        # `accepted` echoes each id as the app wrote it. An id repeated within one batch appears once.
        accepted_ids = [p.raw_id for p in accepted]
        logger.info("device-events: token=%s items=%d accepted=%d duplicates=%d rejected=%d skew=%s",
                    token.token_id, len(items), len(accepted_ids), duplicates, len(rejected),
                    "n/a" if batch_skew is None else f"{batch_skew:.0f}s")
        return {
            "schemaVersion": 1,
            "receivedAt": fmt_utc(received),
            "accepted": accepted_ids,
            "rejected": rejected,
            "duplicates": duplicates,
            "clockSkewSeconds": None if batch_skew is None else round(batch_skew, 1),
        }
    except BatchError as e:
        return _error(e)
