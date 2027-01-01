"""
database/spend_notes/table.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Spend notes: "what did you buy" answers sent from the iOS Shortcut when a bank spend notification arrives
(POST /v1/spend-notes). The note usually arrives before the bank feed has the transaction, so it is stored first and
paired with a transaction later (matching is a separate step).

The raw notification text is always kept, so the parser can be improved and old notes re-parsed. A note the parser
cannot read is stored with parse_status 'unparsed' and amount NULL: nothing is lost. Status starts 'pending'; spend_notes/match.py pairs it with a transaction.
Writes are idempotent on a hash of the note's content, so a Shortcut retry does not create a second note.
"""
from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from typing import Optional

from database.base import BaseTable
from database.connection import get_conn

SCHEMA = """
CREATE TABLE IF NOT EXISTS spend_notes (
    id               TEXT PRIMARY KEY,               -- sha256 of the note's content (idempotency key)
    token_id         TEXT,
    bank             TEXT NOT NULL,                  -- 'commbank', 'wise', 'revolut', or whatever the Shortcut said
    noted_at         TEXT NOT NULL,                  -- the phone's clock, UTC ISO with Z
    received_at      TEXT NOT NULL,                  -- the server's clock
    description      TEXT NOT NULL,                  -- what Dan said he bought
    notification_title TEXT,
    notification_text  TEXT,                         -- raw, as the notification showed it
    parse_status     TEXT NOT NULL CHECK (parse_status IN ('parsed', 'unparsed', 'not_a_spend')),
    amount           REAL,                           -- positive amount, in `currency` (see `direction`)
    currency         TEXT,
    merchant         TEXT,
    status           TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'matched', 'ambiguous', 'expired')),
    matched_tx_id    TEXT,
    matched_tx_source   TEXT,
    matched_tx_currency TEXT,
    match_method     TEXT,                           -- 'amount' or 'time_only'
    matched_at       TEXT,
    matched_table    TEXT,                           -- 'transactions' or 'transactions_staging'
    edited_at        TEXT,                           -- set when the owner changes the text on the Dashboard
    deleted_at       TEXT,                           -- soft delete: the row stays, so a resend cannot bring the note back
    original_description TEXT,                       -- the wording before the first edit
    direction        TEXT NOT NULL DEFAULT 'spend'   -- 'spend' (money out) or 'credit' (money in: amount is still positive)
)
"""

_INDEX = "CREATE INDEX IF NOT EXISTS idx_spend_notes_status ON spend_notes(status, noted_at)"


@dataclass
class SpendNote:
    id: str
    token_id: Optional[str]
    bank: str
    noted_at: str
    received_at: str
    description: str
    notification_title: Optional[str]
    notification_text: Optional[str]
    parse_status: str
    amount: Optional[float] = None
    currency: Optional[str] = None
    merchant: Optional[str] = None
    direction: str = "spend"


_COLS = ("id", "token_id", "bank", "noted_at", "received_at", "description", "notification_title", "notification_text",
         "parse_status", "amount", "currency", "merchant", "direction")


def init_schema(conn: sqlite3.Connection) -> None:
    conn.execute(SCHEMA)
    have = {r[1] for r in conn.execute("PRAGMA table_info(spend_notes)")}
    for col in ("match_method", "matched_at", "matched_table", "edited_at", "deleted_at", "original_description"):   # older tables
        if col not in have:
            conn.execute(f"ALTER TABLE spend_notes ADD COLUMN {col} TEXT")
    if "direction" not in have:
        conn.execute("ALTER TABLE spend_notes ADD COLUMN direction TEXT NOT NULL DEFAULT 'spend'")
    conn.execute(_INDEX)


def insert_note(conn: sqlite3.Connection, n: SpendNote) -> bool:
    """True if stored now, False if the same note was already on file (a resend)."""
    cur = conn.execute(
        f"INSERT OR IGNORE INTO spend_notes ({', '.join(_COLS)}) VALUES ({', '.join('?' * len(_COLS))})",
        tuple(getattr(n, c) for c in _COLS))
    return cur.rowcount > 0


class SpendNotesTable(BaseTable[SpendNote]):

    def init(self) -> None:
        with get_conn() as conn:
            init_schema(conn)

    def insert(self, record: SpendNote) -> None:
        with get_conn() as conn:
            insert_note(conn, record)


table = SpendNotesTable()
