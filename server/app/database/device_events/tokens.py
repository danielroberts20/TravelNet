"""
database/device_events/tokens.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Per-device upload tokens for POST /v1/device-events.

A token looks like `tnd_<id>_<secret>`. Only its SHA-256 is stored (the secret is 256 random bits, so a plain hash is
enough and a database leak reveals nothing usable). The id lets the server find the row without hashing every token,
and names the token in logs and in the `token_id` column of every row it uploads. Tokens are write-only: they open
that one route and nothing else. A token can be revoked at any time; `last_seen_at` shows which are still in use.

The plain token exists only at issue time: issue_token() returns it once and it is never stored or logged. The functions
take a connection, so scripts/device_token.py, the route and the tests all use the same code.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import re
import secrets
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Optional

from database.base import BaseTable
from database.connection import get_conn

PREFIX = "tnd"
DEVICE_EVENTS_SCOPE = "device-events:write"
SPEND_NOTES_SCOPE = "spend-notes:write"
SCOPES = (DEVICE_EVENTS_SCOPE, SPEND_NOTES_SCOPE)
LAST_SEEN_MIN_INTERVAL_S = 60   # do not write last_seen_at on every request
_TOKEN_RE = re.compile(r"^tnd_([0-9a-f]{8})_([A-Za-z0-9_-]{20,128})$")

SCHEMA = """
CREATE TABLE IF NOT EXISTS device_tokens (
    token_id      TEXT PRIMARY KEY,
    label         TEXT NOT NULL,                  -- a human name, e.g. "iPhone"; never the secret
    token_hash    TEXT NOT NULL UNIQUE,           -- sha256 hex of the whole token
    scope         TEXT NOT NULL DEFAULT 'device-events:write',
    allowed_device_ids TEXT NOT NULL DEFAULT '[]',   -- JSON list: the only deviceIDs this token may upload for
    created_at    TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
    last_seen_at  TEXT,
    revoked_at    TEXT
)
"""


@dataclass
class DeviceToken:
    token_id: str
    label: str
    scope: str
    created_at: str
    last_seen_at: Optional[str]
    revoked_at: Optional[str]
    allowed_device_ids: tuple = ()


MAX_ALLOWED_DEVICES = 8


def clean_device_id(value: str) -> str:
    v = (value or "").strip()
    if not v or len(v) > 128 or re.search(r"[\x00-\x1f\x7f]", v):
        raise ValueError("a device id must be 1 to 128 characters with no control characters")
    return v


def _cur(conn: sqlite3.Connection) -> sqlite3.Cursor:
    """A cursor whose rows read by column name, whatever row_factory the caller's connection has."""
    cur = conn.cursor()
    cur.row_factory = sqlite3.Row
    return cur


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _fmt(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def hash_token(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def init_schema(conn: sqlite3.Connection) -> None:
    conn.execute(SCHEMA)


def issue_token(conn: sqlite3.Connection, label: str, allowed_device_ids, scope: str = DEVICE_EVENTS_SCOPE) -> tuple[str, str]:
    """Create a token that may upload only for `allowed_device_ids` (at least one: normally the phone and its watch).
    Returns (token_id, plain_token). The plain token cannot be recovered afterwards."""
    label = (label or "").strip()
    if not label or len(label) > 80:
        raise ValueError("label must be 1 to 80 characters")
    if scope not in SCOPES:
        raise ValueError(f"scope must be one of: {', '.join(SCOPES)}")
    ids = sorted({clean_device_id(i) for i in allowed_device_ids or []})
    if scope == SPEND_NOTES_SCOPE:
        ids = ids[:MAX_ALLOWED_DEVICES]          # device ids mean nothing to this scope
    elif not ids or len(ids) > MAX_ALLOWED_DEVICES:
        raise ValueError(f"a token needs 1 to {MAX_ALLOWED_DEVICES} allowed device ids")
    token_id = secrets.token_hex(4)
    token = f"{PREFIX}_{token_id}_{secrets.token_urlsafe(32)}"
    conn.execute("INSERT INTO device_tokens (token_id, label, token_hash, allowed_device_ids, scope) VALUES (?, ?, ?, ?, ?)",
                 (token_id, label, hash_token(token), json.dumps(ids), scope))
    return token_id, token


def allow_device(conn: sqlite3.Connection, token_id: str, device_id: str) -> bool:
    """Add a device id to a live token's set (for example a replacement watch). False if the token is unknown or revoked."""
    row = _cur(conn).execute("SELECT allowed_device_ids FROM device_tokens WHERE token_id = ? AND revoked_at IS NULL",
                             (token_id,)).fetchone()
    if row is None:
        return False
    ids = sorted(set(json.loads(row["allowed_device_ids"])) | {clean_device_id(device_id)})
    if len(ids) > MAX_ALLOWED_DEVICES:
        raise ValueError(f"a token may allow at most {MAX_ALLOWED_DEVICES} device ids")
    conn.execute("UPDATE device_tokens SET allowed_device_ids = ? WHERE token_id = ?", (json.dumps(ids), token_id))
    return True


def _record(row) -> DeviceToken:
    return DeviceToken(row["token_id"], row["label"], row["scope"], row["created_at"], row["last_seen_at"],
                       row["revoked_at"], tuple(json.loads(row["allowed_device_ids"] or "[]")))


def revoke_token(conn: sqlite3.Connection, token_id: str, now: Optional[datetime] = None) -> bool:
    """Revoke by id. True if it was active, False if unknown or already revoked."""
    cur = conn.execute("UPDATE device_tokens SET revoked_at = ? WHERE token_id = ? AND revoked_at IS NULL",
                       (_fmt(now or _now()), token_id))
    return cur.rowcount > 0


def verify_token(conn: sqlite3.Connection, presented: Optional[str], now: Optional[datetime] = None) -> Optional[DeviceToken]:
    """The token's row when `presented` is a live token, else None. Constant-time on the hash; touches last_seen_at
    (at most once a minute per token)."""
    m = _TOKEN_RE.match(presented or "")
    if not m:
        return None
    row = _cur(conn).execute("SELECT * FROM device_tokens WHERE token_id = ?", (m.group(1),)).fetchone()
    if row is None or not hmac.compare_digest(row["token_hash"], hash_token(presented)):
        return None
    if row["revoked_at"] is not None:
        return None
    now = now or _now()
    conn.execute(
        "UPDATE device_tokens SET last_seen_at = ? WHERE token_id = ? AND (last_seen_at IS NULL OR last_seen_at < ?)",
        (_fmt(now), row["token_id"], _fmt(now - timedelta(seconds=LAST_SEEN_MIN_INTERVAL_S))))
    return _record(row)


def list_tokens(conn: sqlite3.Connection) -> list[DeviceToken]:
    rows = _cur(conn).execute("SELECT * FROM device_tokens ORDER BY created_at, token_id").fetchall()
    return [_record(r) for r in rows]


def is_active(conn: sqlite3.Connection, token_id: Optional[str]) -> bool:
    """True when the token exists and is not revoked. Used by the heartbeat alert to skip retired devices."""
    if not token_id:
        return False
    row = _cur(conn).execute("SELECT revoked_at FROM device_tokens WHERE token_id = ?", (token_id,)).fetchone()
    return row is not None and row["revoked_at"] is None


class DeviceTokensTable(BaseTable[DeviceToken]):

    def init(self) -> None:
        with get_conn() as conn:
            init_schema(conn)

    def insert(self, record: DeviceToken) -> None:
        raise NotImplementedError("tokens are created with issue_token(), which generates the secret")


table = DeviceTokensTable()
