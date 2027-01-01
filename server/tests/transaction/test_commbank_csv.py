"""
test_commbank_csv.py — CommBank CSV parsing and the duplicate check. All rows are invented.
"""

import json

import pytest

from conftest import db, row_count
from database.transaction.ingest.commbank import CommbankParseError, parse_commbank_csv
from test_commbank_insert import run_insert

HEADER = "Transaction Date,Description,Amount,Balance"


def make_csv(*rows):
    """rows newest first, as the bank writes them."""
    return "\n".join([HEADER, *rows]).encode("utf-8-sig")


SAMPLE = make_csv(
    "06/01/2030,Fast Transfer from Sam Example To PayID Phone Pizza,20,88.00",
    "05/01/2030,Transfer to Alex Example CommBank app Tickets,-15.00,68.00",
    "05/01/2030,Transfer to Other Bank NetBank Rent Share,-10.00,83.00",
    "04/01/2030,Test Bar Card xx1234,-5.00,93.00",
    "04/01/2030,Test Bar Card xx1234,-5.00,98.00",
    "03/01/2030,Withdrawal CBA ATM Testville,-20.00,103.00",
    '02/01/2030,"Test Grocer, Testville",-7.00,123.00',
)


def by_start(txs, text):
    return next(t for t in txs if t["description"].startswith(text))


def test_parses_oldest_first():
    txs = parse_commbank_csv(SAMPLE)
    assert len(txs) == 7
    assert txs[0]["description"] == "Test Grocer, Testville"
    assert len({t["id"] for t in txs}) == 7  # identical charges keep separate ids


def test_card_suffix_and_transfer_memos_are_split_off():
    txs = parse_commbank_csv(SAMPLE)
    bar = by_start(txs, "Test Bar")
    assert (bar["description"], bar["card_suffix"]) == ("Test Bar", "1234")
    assert by_start(txs, "Transfer to Alex")["notes"] == ["CommBank app Tickets"]
    assert by_start(txs, "Transfer to Other")["description"] == "Transfer to Other Bank NetBank"
    assert by_start(txs, "Transfer to Other")["notes"] == ["Rent Share"]
    assert by_start(txs, "Fast Transfer")["description"] == "Fast Transfer from Sam Example"


def test_fields_mapped(db):
    assert run_insert(db, parse_commbank_csv(SAMPLE)) == (7, 0, 0)
    rows = {r["description"]: r for r in db.execute("SELECT * FROM transactions").fetchall()}
    assert rows["Withdrawal CBA ATM Testville"]["transaction_detail"] == "ATM"
    assert rows["Transfer to Alex Example"]["payee"] == "Alex Example"
    assert rows["Fast Transfer from Sam Example"]["payer"] == "Sam Example"
    assert json.loads(rows["Test Bar"]["raw"])["card_suffix"] == "1234"
    assert rows["Test Bar"]["timestamp"] == "2030-01-04T12:00:00Z"


def test_reupload_is_idempotent(db):
    run_insert(db, parse_commbank_csv(SAMPLE))
    assert run_insert(db, parse_commbank_csv(SAMPLE)) == (0, 7, 0)
    assert row_count(db) == 7


def test_reworded_rows_are_not_inserted_twice(db):
    run_insert(db, parse_commbank_csv(SAMPLE))
    reworded = SAMPLE.replace(b"Test Grocer, Testville", b"TEST GROCER 0001").replace(b"Test Bar", b"TESTBAR PTY")
    assert run_insert(db, parse_commbank_csv(reworded)) == (0, 7, 0)
    assert row_count(db) == 7


def test_repeat_with_the_same_balance_survives(db):
    run_insert(db, parse_commbank_csv(make_csv("01/02/2030,Test Cafe,-5.00,95.00")))
    # bought, refunded, bought again: same date, amount and balance twice, one already stored
    later = make_csv(
        "01/02/2030,TEST CAFE AU,-5.00,95.00",
        "01/02/2030,TEST CAFE AU,5.00,100.00",
        "01/02/2030,TEST CAFE AU,-5.00,95.00",
    )
    assert run_insert(db, parse_commbank_csv(later)) == (2, 1, 0)
    assert row_count(db) == 3


@pytest.mark.parametrize("payload", [
    b"",
    b"Date,Details\n01/01/2030,x",
    make_csv(),
    make_csv("01/01/2030,Test,-5.00"),
    make_csv("01/01/2030,Test,abc,5.00"),
    make_csv("02/01/2030,Test,-5.00,50.00", "01/01/2030,Test,-5.00,100.00"),
])
def test_rejects_bad_files(payload):
    with pytest.raises(CommbankParseError):
        parse_commbank_csv(payload)
