"""The review card for an ambiguous spend note: pick a payment, or none of them, and undo."""
import sqlite3
from datetime import timedelta

import pytest

from database.review import spend_note
from database.spend_notes import table as notes
from spend_notes.match import match_pending
from test_spend_notes_match import NOW, note, status, tx


@pytest.fixture
def db(monkeypatch):
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    notes.init_schema(conn)
    conn.execute("""CREATE TABLE transactions (id TEXT, source TEXT, bank TEXT, timestamp TEXT, amount REAL, currency TEXT,
                    description TEXT, is_internal INTEGER DEFAULT 0, state TEXT)""")
    conn.execute("CREATE TABLE transition_timezone (transitioned_at TEXT, to_tz TEXT)")
    monkeypatch.setattr("spend_notes.match.review_queue.add", lambda *a, **k: None)
    t0 = NOW - timedelta(hours=1)
    tx(conn, "A", "Revolut", t0 + timedelta(minutes=3), -4.50, "AUD")
    tx(conn, "B", "Revolut", t0 + timedelta(minutes=40), -4.50, "AUD")
    note(conn, "n1", "revolut", t0, 4.50, "AUD")
    match_pending(conn, NOW)
    return conn


ITEM = {"ref_key": "n1", "status": "open"}


def test_card_lists_each_payment_and_pairs_the_tapped_one(db):
    ex = spend_note.explain(db, ITEM)
    chips = [a["id"] for a in ex["actions"] if a.get("chip")]
    assert chips == ["pay:A:revolut:AUD", "pay:B:revolut:AUD", "none_of_these"]
    out = spend_note.apply(db, ITEM, chips[1], {}, {})
    assert out["close"] == ("resolved", "paired by hand")
    assert status(db, "n1")["matched_tx_id"] == "B"
    spend_note.undo(db, ITEM, {"after": {"ledger": out["ledger"]}})
    assert status(db, "n1")["status"] == "ambiguous" and status(db, "n1")["matched_tx_id"] is None


def test_none_of_these_leaves_the_note_unpaired(db):
    assert spend_note.apply(db, ITEM, "none_of_these", {}, {})["close"][0] == "dismissed"
    assert status(db, "n1")["status"] == "expired"
    match_pending(db, NOW)
    assert status(db, "n1")["status"] == "expired"
