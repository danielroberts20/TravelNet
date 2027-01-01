"""
Re-read the stored notification text of spend notes the parser could not read, with the parser as it is now.

Run after the parser learns a new format (inside the API container, which has the database):

  docker exec travelnet python3 -m scripts.reparse_spend_notes

A note that now parses gets its amount, currency, merchant and direction. One that had expired for want of a match goes
back to pending so the matcher tries it again (the bank's statement may have arrived since). A note already paired, by the
matcher or by hand, keeps its pairing. Nothing is deleted and nothing is parsed twice: a parsed note is never touched.
"""
from __future__ import annotations

import sqlite3
import sys

from database.connection import get_conn
from spend_notes.match import match_pending
from spend_notes.parse import parse_notification


def reparse(conn: sqlite3.Connection) -> dict:
    """Update the unparsed notes that now parse. The caller commits. Returns counts."""
    conn.row_factory = sqlite3.Row
    out = {"looked_at": 0, "parsed": 0, "reopened": 0, "not_a_spend": 0}
    rows = conn.execute("SELECT id, bank, notification_title, notification_text, status FROM spend_notes "
                        "WHERE parse_status = 'unparsed' AND deleted_at IS NULL").fetchall()
    for r in rows:
        out["looked_at"] += 1
        p = parse_notification(r["bank"], r["notification_title"] or "", r["notification_text"] or "")
        if p.status == "unparsed":
            continue
        reopen = r["status"] == "expired"
        conn.execute("UPDATE spend_notes SET parse_status = ?, amount = ?, currency = ?, merchant = ?, direction = ?, "
                     "status = CASE WHEN ? THEN 'pending' ELSE status END WHERE id = ?",
                     (p.status, p.amount, p.currency, p.merchant, p.direction, int(reopen), r["id"]))
        out["parsed" if p.status == "parsed" else "not_a_spend"] += 1
        out["reopened"] += int(reopen and p.status == "parsed")
    return out


def main() -> int:
    with get_conn() as conn:
        counts = reparse(conn)
        counts["match"] = match_pending(conn)
    print(counts)
    return 0


if __name__ == "__main__":
    sys.exit(main())
