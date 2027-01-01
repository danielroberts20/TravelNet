"""
spend_notes/edit.py
~~~~~~~~~~~~~~~~~~~
The owner's own changes to spend notes, from the Dashboard: add one to a transaction, reword one, pair an unmatched one by
hand, delete one. A transaction has at most one note. The matcher never rewrites a note's text, and only tries pending
notes, so nothing here is undone by a later match, resend or statement upload.
"""
from __future__ import annotations

import sqlite3
import uuid
from datetime import datetime, timezone
from typing import Optional


class NoteError(Exception):
    def __init__(self, status: int, detail: str):
        super().__init__(detail)
        self.status, self.detail = status, detail


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _note_for_tx(conn, tx_id: str) -> Optional[sqlite3.Row]:
    return conn.execute("SELECT * FROM spend_notes WHERE status = 'matched' AND deleted_at IS NULL AND matched_tx_id = ?",
                        (tx_id,)).fetchone()


def _live_note(conn, note_id: str) -> sqlite3.Row:
    note = conn.execute("SELECT * FROM spend_notes WHERE id = ? AND deleted_at IS NULL", (note_id,)).fetchone()
    if note is None:
        raise NoteError(404, "No such note")
    return note


def _close_review(conn, note_id: str, resolution: str) -> None:
    conn.execute("UPDATE review_queue SET status = 'resolved', resolution = ?, resolved_at = ?, resolved_by = 'manual', "
                 "snoozed_until = NULL WHERE kind = 'ambiguous_spend_note' AND ref_key = ? AND resolved_at IS NULL",
                 (resolution, _now(), note_id))


def _reword(conn, note, description: str) -> None:
    if description != note["description"]:
        conn.execute("UPDATE spend_notes SET original_description = COALESCE(original_description, description), "
                     "description = ?, edited_at = ? WHERE id = ?", (description, _now(), note["id"]))


def save(conn, description: str, note_id: Optional[str] = None, tx: Optional[tuple[str, str, str]] = None) -> dict:
    """With `note_id`: reword that note, and pair it with `tx` if given. Without: reword the transaction's note, or add
    one. `tx` is (id, source, currency). The caller commits."""
    description = description.strip()
    if not description:
        raise NoteError(400, "The note is empty; delete it instead")
    row = None
    if tx is not None:
        row = conn.execute("SELECT id, source, currency, bank, timestamp, amount, merchant FROM transactions "
                           "WHERE id = ? AND source = ? AND currency = ?", tx).fetchone()
        if row is None:
            raise NoteError(404, "Transaction not found")

    if note_id is None:
        if row is None:
            raise NoteError(400, "Give a note or a transaction")
        note = _note_for_tx(conn, row["id"])
        if note is not None:
            _reword(conn, note, description)
            return {"id": note["id"], "created": False}
        now, new_id = _now(), "dash-" + uuid.uuid4().hex
        values = {
            "id": new_id, "token_id": "dashboard", "bank": (row["bank"] or "").lower(), "noted_at": row["timestamp"],
            "received_at": now, "description": description, "parse_status": "parsed", "amount": abs(row["amount"]),
            "currency": row["currency"], "merchant": row["merchant"], "status": "matched", "matched_tx_id": row["id"],
            "matched_tx_source": row["source"], "matched_tx_currency": row["currency"], "match_method": "manual",
            "matched_at": now, "matched_table": "transactions", "edited_at": now,
            "direction": "credit" if row["amount"] > 0 else "spend",
        }
        conn.execute(f"INSERT INTO spend_notes ({', '.join(values)}) VALUES ({', '.join('?' * len(values))})",
                     tuple(values.values()))
        return {"id": new_id, "created": True}

    note = _live_note(conn, note_id)
    if row is not None and not (note["status"] == "matched" and note["matched_tx_id"] == row["id"]):
        if _note_for_tx(conn, row["id"]) is not None:
            raise NoteError(409, "That transaction already has a note")
        conn.execute("UPDATE spend_notes SET status = 'matched', matched_tx_id = ?, matched_tx_source = ?, "
                     "matched_tx_currency = ?, match_method = 'manual', matched_at = ?, matched_table = 'transactions' "
                     "WHERE id = ?", (row["id"], row["source"], row["currency"], _now(), note_id))
        _close_review(conn, note_id, "paired by hand")
    _reword(conn, note, description)
    return {"id": note_id, "created": False}


def delete(conn, note_id: str) -> None:
    _live_note(conn, note_id)
    conn.execute("UPDATE spend_notes SET deleted_at = ? WHERE id = ?", (_now(), note_id))
    _close_review(conn, note_id, "note deleted")
