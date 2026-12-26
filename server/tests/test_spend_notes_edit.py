"""Dashboard note editing: add, reword, hand pairing, delete, and nothing undone by a later match."""
from datetime import timedelta

import pytest

from database.review import queue as review
from spend_notes import edit
from spend_notes.match import match_pending
from test_spend_notes_match import NOW, db, note, status, tx  # noqa: F401  (db is a fixture)

T0 = NOW - timedelta(hours=1)


@pytest.fixture
def base(db):  # noqa: F811
    db.execute("ALTER TABLE transactions ADD COLUMN merchant TEXT")
    for name, decl in review._ADDED_COLUMNS:
        db.execute(f"ALTER TABLE review_queue ADD COLUMN {name} {decl}")
    tx(db, "A", "Revolut", T0, -4.50, "AUD")
    tx(db, "B", "Revolut", T0 - timedelta(days=9), -7.00, "AUD")
    return db


def row(conn, nid):
    return conn.execute("SELECT * FROM spend_notes WHERE id = ?", (nid,)).fetchone()


def test_add_then_reword_keeps_one_note_and_the_first_wording(base):
    a = edit.save(base, "coffee", tx=("A", "revolut", "AUD"))
    b = edit.save(base, "flat white", tx=("A", "revolut", "AUD"))
    assert a["created"] and not b["created"] and a["id"] == b["id"]
    n = row(base, a["id"])
    assert (n["description"], n["original_description"], n["match_method"]) == ("flat white", "coffee", "manual")


def test_pair_an_unmatched_note_by_hand_and_refuse_a_taken_row(base):
    note(base, "n1", "wise", T0, 1.00, "AUD")
    edit.save(base, "thing", note_id="n1", tx=("B", "revolut", "AUD"))
    assert tuple(status(base, "n1")) == ("matched", "B", "manual")
    edit.save(base, "coffee", tx=("A", "revolut", "AUD"))
    with pytest.raises(edit.NoteError):
        edit.save(base, "thing", note_id="n1", tx=("A", "revolut", "AUD"))


def test_delete_hides_it_from_the_matcher_and_frees_the_row(base):
    note(base, "n1", "revolut", T0, 4.50, "AUD")
    edit.delete(base, "n1")
    assert match_pending(base, NOW)["matched"] == 0
    assert edit.save(base, "new", tx=("A", "revolut", "AUD"))["created"]
    with pytest.raises(edit.NoteError):
        edit.save(base, "back", note_id="n1")


def test_empty_text_and_unknown_transaction_are_refused(base):
    for text, key in ((" ", ("A", "revolut", "AUD")), ("x", ("Z", "revolut", "AUD"))):
        with pytest.raises(edit.NoteError):
            edit.save(base, text, tx=key)


def test_a_staging_pairing_moves_to_the_listed_row(base):
    note(base, "n1", "revolut", T0, 4.50, "AUD")
    base.execute("UPDATE spend_notes SET status='matched', matched_tx_id='api-1', match_method='amount', "
                 "matched_table='transactions_staging'")
    match_pending(base, NOW)
    n = row(base, "n1")
    assert (n["matched_tx_id"], n["matched_table"]) == ("A", "transactions")
