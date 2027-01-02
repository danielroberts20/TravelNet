"""Matching spend notes to transactions: amount/currency/window, Wise multi-leg, ambiguity, expiry, one note per transaction."""
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest
from bank_fixtures import queue_tables

from database.spend_notes import table as notes
from spend_notes.match import match_pending

NOW = datetime(2026, 12, 20, 6, 0, tzinfo=timezone.utc)


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


@pytest.fixture
def db(monkeypatch):
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    notes.init_schema(conn)
    conn.execute("""CREATE TABLE transactions (id TEXT, source TEXT, bank TEXT, timestamp TEXT, amount REAL, currency TEXT,
                    description TEXT, is_internal INTEGER DEFAULT 0, state TEXT)""")
    conn.execute("""CREATE TABLE transactions_staging (id TEXT, source TEXT, bank TEXT, timestamp TEXT, amount REAL, currency TEXT,
                    description TEXT, is_internal INTEGER DEFAULT 0, state TEXT)""")
    conn.execute("CREATE TABLE transition_timezone (transitioned_at TEXT, to_tz TEXT)")
    queue_tables(conn)
    monkeypatch.setattr("spend_notes.match.review_queue.add",
                        lambda domain, kind, ref, title, payload=None, conn=None: conn.execute(
                            "INSERT OR IGNORE INTO review_queue (domain, kind, ref_key, title, payload, created_at) VALUES (?,?,?,?,?,?)",
                            (domain, kind, ref, title, "{}", "now")).lastrowid)
    return conn


def tx(conn, id_, bank, when, amount, cur, source=None, desc=""):
    conn.execute("INSERT INTO transactions (id, source, bank, timestamp, amount, currency, description) VALUES (?,?,?,?,?,?,?)",
                 (id_, source or bank.lower(), bank, iso(when), amount, cur, desc))


def note(conn, nid, bank, when, amount, cur, parse="parsed", desc="thing"):
    conn.execute("INSERT INTO spend_notes (id, token_id, bank, noted_at, received_at, description, parse_status, amount, currency) "
                 "VALUES (?,?,?,?,?,?,?,?,?)", (nid, "phone", bank, iso(when), iso(when), desc, parse, amount, cur))


def status(conn, nid):
    return conn.execute("SELECT status, matched_tx_id, match_method FROM spend_notes WHERE id=?", (nid,)).fetchone()


def test_matches_by_amount_currency_and_window(db):
    t0 = NOW - timedelta(hours=1)
    tx(db, "A", "Revolut", t0 + timedelta(minutes=2), -4.50, "AUD")
    tx(db, "B", "Revolut", t0, -4.60, "AUD")
    note(db, "n1", "revolut", t0, 4.50, "AUD")
    assert match_pending(db, NOW)["matched"] == 1
    assert tuple(status(db, "n1")) == ("matched", "A", "amount")


def test_nothing_yet_waits_then_matches_when_the_feed_lands(db):
    t0 = NOW - timedelta(hours=1)
    note(db, "n1", "commbank", t0, 17.90, "AUD")
    assert match_pending(db, NOW)["waiting"] == 1 and status(db, "n1")["status"] == "pending"
    tx(db, "C", "CommBank", t0 + timedelta(minutes=5), -17.90, "AUD")
    assert match_pending(db, NOW)["matched"] == 1


def test_wrong_currency_or_bank_or_outside_window_does_not_match(db):
    t0 = NOW - timedelta(hours=1)
    tx(db, "A", "Revolut", t0, -4.50, "USD")
    tx(db, "B", "Wise", t0, -4.50, "AUD")
    tx(db, "C", "Revolut", t0 - timedelta(days=4), -4.50, "AUD")
    note(db, "n1", "revolut", t0, 4.50, "AUD")
    assert match_pending(db, NOW)["matched"] == 0


def test_wise_split_currency_legs_pair_as_one_purchase(db):
    t0 = NOW - timedelta(hours=1)
    d = "Card transaction of 19.80 AUD issued by Mcdonalds"
    tx(db, "CARD-1", "Wise", t0, -17.86, "AUD", source="137_AUD", desc=d)
    tx(db, "CARD-1", "Wise", t0, -0.99, "GBP", source="137_GBP", desc=d)
    note(db, "n1", "wise", t0, 19.80, "AUD")
    assert match_pending(db, NOW)["matched"] == 1
    assert status(db, "n1")["matched_tx_id"] == "CARD-1"


def test_two_identical_spends_far_apart_in_time_pick_nearest(db):
    t0 = NOW - timedelta(hours=10)
    tx(db, "A", "CommBank", t0 + timedelta(minutes=3), -4.50, "AUD")
    tx(db, "B", "CommBank", t0 + timedelta(hours=5), -4.50, "AUD")
    note(db, "n1", "commbank", t0, 4.50, "AUD")
    match_pending(db, NOW)
    assert status(db, "n1")["matched_tx_id"] == "A"


def test_close_ties_are_ambiguous_and_reviewed(db):
    t0 = NOW - timedelta(hours=1)
    tx(db, "A", "Revolut", t0 + timedelta(minutes=3), -4.50, "AUD")
    tx(db, "B", "Revolut", t0 + timedelta(minutes=40), -4.50, "AUD")
    note(db, "n1", "revolut", t0, 4.50, "AUD")
    assert match_pending(db, NOW)["ambiguous"] == 1
    assert db.execute("SELECT kind FROM review_queue").fetchone()[0] == "ambiguous_spend_note"
    assert match_pending(db, NOW) == {"matched": 0, "ambiguous": 0, "expired": 0, "waiting": 0}


def test_a_transaction_takes_one_note(db):
    t0 = NOW - timedelta(hours=1)
    tx(db, "A", "Revolut", t0, -4.50, "AUD")
    note(db, "n1", "revolut", t0, 4.50, "AUD")
    note(db, "n2", "revolut", t0 + timedelta(minutes=1), 4.50, "AUD")
    match_pending(db, NOW)
    assert status(db, "n1")["status"] == "matched" and status(db, "n2")["status"] == "pending"


def test_commbank_statement_row_with_only_a_date_matches(db):
    noted = datetime(2026, 12, 20, 5, 52, tzinfo=timezone.utc)
    tx(db, "CBA-1", "CommBank", datetime(2026, 12, 21, 12, 0, tzinfo=timezone.utc), -17.90, "AUD")
    note(db, "n1", "commbank", noted, 17.90, "AUD")
    assert match_pending(db, NOW + timedelta(days=1))["matched"] == 1


def test_unparsed_note_pairs_only_with_a_single_nearby_spend(db):
    t0 = NOW - timedelta(hours=1)
    tx(db, "A", "Wise", t0 + timedelta(minutes=1), -9.80, "AUD")
    note(db, "n1", "wise", t0, None, None, parse="unparsed")
    match_pending(db, NOW)
    assert tuple(status(db, "n1")) == ("matched", "A", "time_only")
    tx(db, "B", "Wise", t0 + timedelta(minutes=2), -3.00, "AUD")
    tx(db, "C", "Wise", t0 + timedelta(minutes=3), -5.00, "AUD")
    note(db, "n2", "wise", t0 + timedelta(minutes=2, seconds=30), None, None, parse="unparsed")
    match_pending(db, NOW)
    assert status(db, "n2")["status"] == "pending"


def test_old_unmatched_note_expires_once_the_feed_has_moved_past_it(db):
    note(db, "n1", "commbank", NOW - timedelta(days=8), 5.00, "AUD")
    assert match_pending(db, NOW) == {"matched": 0, "ambiguous": 0, "expired": 0, "waiting": 1}    # no CommBank rows at all
    tx(db, "OLD", "CommBank", NOW - timedelta(days=20), -1.00, "AUD")
    assert match_pending(db, NOW)["expired"] == 0                                                   # feed still behind the note
    tx(db, "NEW", "CommBank", NOW - timedelta(days=1), -2.00, "AUD")
    assert match_pending(db, NOW)["expired"] == 1


def test_credit_note_matches_money_in_not_money_out(db):
    t0 = NOW - timedelta(hours=1)
    tx(db, "OUT", "CommBank", t0, -45.00, "AUD")
    tx(db, "IN", "CommBank", t0 + timedelta(minutes=2), 45.00, "AUD")
    note(db, "n1", "commbank", t0, 45.00, "AUD")
    db.execute("UPDATE spend_notes SET direction = 'credit' WHERE id = 'n1'")
    assert match_pending(db, NOW)["matched"] == 1
    assert status(db, "n1")["matched_tx_id"] == "IN"


def _split_card(db, t0):
    d = "Card transaction of 37.39 USD issued by Hostel"
    tx(db, "USD-LEG", "Wise", t0, -0.01, "USD", source="137_USD", desc=d)
    tx(db, "AUD-LEG", "Wise", t0, -57.76, "AUD", source="137_AUD", desc=d)


def test_wise_legs_with_their_own_ids_are_one_purchase_and_take_one_note(db):
    t0 = NOW - timedelta(hours=1)
    _split_card(db, t0)
    note(db, "n1", "wise", t0, 37.39, "USD")
    assert match_pending(db, NOW)["matched"] == 1
    assert status(db, "n1")["matched_tx_id"] == "AUD-LEG"
    note(db, "n2", "wise", t0, 37.39, "USD")
    match_pending(db, NOW)
    assert status(db, "n2")["status"] == "pending"          # the other leg is not a second purchase
