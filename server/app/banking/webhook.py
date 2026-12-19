"""
banking/webhook.py
~~~~~~~~~~~~~~~~~~
Endute webhooks (https://endute.com/connect/docs/webhooks): a signed nudge that something changed. An event says which
account and when, never what, so this module only decides what to re-fetch; the data still comes from the API through
the normal sync, and polling keeps running (a missed webhook is never replayed after about a day and a half).

  verify(...)          the HMAC-SHA256 check (`{timestamp}.{raw body}`, key = the endpoint's whsec_ secret, constant time,
                       five-minute replay window)
  handle(event, ...)   what to do for each event type; returns an Action the router carries out

Off unless ENDUTE_WEBHOOK_SECRET is set. Nothing from an event body is ever written to the database.
"""
from __future__ import annotations

import hashlib
import hmac
import logging
import threading
import time
from dataclasses import dataclass

logger = logging.getLogger(__name__)

TOLERANCE_SECONDS = 300
DEBOUNCE_SECONDS = 60           # at most one nudge-driven sync per account per minute
SEEN_TTL_SECONDS = 3 * 3600     # event ids remembered for de-duplication (a retry arrives within hours)
MAX_SEEN = 2000

_lock = threading.Lock()
_seen: dict[str, float] = {}
_last_sync: dict[str, float] = {}


def verify(raw_body: bytes, headers, secret: str, now: float | None = None) -> bool:
    """True if the request carries a valid, recent Endute signature over the raw bytes."""
    timestamp = headers.get("Endute-Webhook-Timestamp", "") or ""
    signature = headers.get("Endute-Webhook-Signature", "") or ""
    if not secret or not timestamp.isdigit():
        return False
    if abs((now if now is not None else time.time()) - int(timestamp)) > TOLERANCE_SECONDS:
        return False
    expected = hmac.new(secret.encode(), timestamp.encode() + b"." + raw_body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(f"v1={expected}", signature)


def already_seen(event_id: str, now: float | None = None) -> bool:
    """Record the event id; True if this id was seen recently (a retry of something already handled)."""
    now = now if now is not None else time.monotonic()
    with _lock:
        for k in [k for k, t in _seen.items() if now - t > SEEN_TTL_SECONDS] if len(_seen) > MAX_SEEN // 2 else []:
            del _seen[k]
        if event_id in _seen:
            return True
        if len(_seen) >= MAX_SEEN:
            _seen.clear()
        _seen[event_id] = now
        return False


def debounced(key: str, now: float | None = None) -> bool:
    """True if a nudge-driven sync for this key ran within DEBOUNCE_SECONDS (so skip); otherwise records one now."""
    now = now if now is not None else time.monotonic()
    with _lock:
        last = _last_sync.get(key)
        if last is not None and now - last < DEBOUNCE_SECONDS:
            return True
        _last_sync[key] = now
        return False


@dataclass
class Action:
    kind: str                       # 'none' | 'sync' | 'notify'
    account_ids: tuple[str, ...] = ()   # Endute account ids to sync
    title: str = ""
    body: str = ""
    detail: str = ""                # short log note (never data from the event)


SYNC_TYPES = {"account.transactions.available", "account.pending_transactions.available"}


def handle(event: dict) -> Action:
    kind = event.get("type")
    data = event.get("data") if isinstance(event.get("data"), dict) else {}
    if kind in SYNC_TYPES:
        account = data.get("account_id")
        if isinstance(account, str) and account:
            return Action("sync", (account,), detail=kind)
        return Action("none", detail=f"{kind} without an account id")
    if kind == "webhook.verify":
        code = data.get("code")
        if isinstance(code, str) and code:
            return Action("notify", title="Endute webhook code",
                          body=f"Enter {code} on the endpoint in the Endute portal (valid for an hour).",
                          detail="verification code sent")
        return Action("none", detail="webhook.verify without a code")
    if kind == "connection.status.changed":
        status = data.get("status")
        if status and status != "linked":
            n = len(data.get("account_ids") or [])
            return Action("notify", title="Endute connection changed",
                          body=f"A bank connection is now '{status}' ({n} account(s)). Check consent in the Endute portal.",
                          detail=f"connection {status}")
        return Action("none", detail="connection linked")
    # webhook.test, account.balance.updated and anything new: acknowledge and do nothing
    return Action("none", detail=str(kind))
