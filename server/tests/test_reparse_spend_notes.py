"""scripts/reparse_spend_notes.py: unparsed notes that now parse are updated, expired ones reopen, paired ones stay paired."""
import sqlite3

import pytest

from database.spend_notes import table as notes
from scripts.reparse_spend_notes import reparse

PAID = "You've been paid $588.48 into your account ending 2275."


@pytest.fixture
def db():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    notes.init_schema(conn)
    return conn


def add(conn, nid, text, status, matched=None):
    conn.execute("INSERT INTO spend_notes (id, bank, noted_at, received_at, description, notification_text, parse_status, "
                 "status, matched_tx_id) VALUES (?, 'commbank', '2026-12-31T08:43:51Z', '2026-12-31T08:43:51Z', 'pay', ?, "
                 "'unparsed', ?, ?)", (nid, text, status, matched))


def test_reparse_reads_credits_and_reopens_expired(db):
    add(db, "expired", PAID, "expired")
    add(db, "paired", PAID, "matched", matched="CBA-1")
    add(db, "unknown", "Something nobody has seen", "pending")
    assert reparse(db) == {"looked_at": 3, "parsed": 2, "reopened": 1, "not_a_spend": 0}
    rows = {r["id"]: r for r in db.execute("SELECT * FROM spend_notes")}
    assert (rows["expired"]["status"], rows["expired"]["direction"], rows["expired"]["amount"]) == ("pending", "credit", 588.48)
    assert (rows["paired"]["status"], rows["paired"]["matched_tx_id"]) == ("matched", "CBA-1")
    assert rows["unknown"]["parse_status"] == "unparsed"
    assert reparse(db)["parsed"] == 0           # nothing is parsed twice
