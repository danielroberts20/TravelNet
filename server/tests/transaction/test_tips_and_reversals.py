"""Tips, fees, failed payments and re-uploads: the ledger keeps one row per statement line and counts only money
that moved."""

import csv
import io
import zipfile
from unittest.mock import patch

from banking.reconcile import money_moved, reconcile, statement_id
from conftest import db, make_revolut_csv, row_count  # noqa: F401
from database.transaction.states import mark_reversed_holds, moved_money


def row(i, day, amount, desc="Card transaction", cur="USD", source="137103728_USD", **extra):
    return {"id": i, "source": source, "currency": cur, "timestamp": f"{day}T10:00:00Z", "amount": amount,
            "description": desc, "merchant": None, "fees": 0.0} | extra


def api(i, key, amount, day="2026-03-10", desc="Card transaction", cur="USD", gbp=None):
    return row(i, day, amount, desc, cur, "endute_7", upstream_id=f"137103728.{key}", amount_gbp=gbp)


def test_a_tipped_payment_pairs_the_equal_amounts_first():
    a = [api("a1", "CARD-1.1", -20.0, gbp=-15.0), api("a2", "CARD-1.2", -0.01, "2026-03-11", gbp=-0.01)]
    m = [row("CARD-1", "2026-03-11", -0.01, amount_gbp=-0.01),
         row("CARD-1#20260310133000", "2026-03-10", -20.0, amount_gbp=-15.0)]
    r = reconcile(a, m)
    assert r.matched == 2 and r.flags == []


def test_a_transfer_id_without_a_timestamp_is_read_and_its_fee_explains_the_gap():
    assert statement_id({"upstream_id": "137103780.TRANSFER-5"}) == "TRANSFER-5"
    a = [api("f", "FEE-TRANSFER-5", -0.50, cur="AUD"),
         api("t", "TRANSFER-5", -30.00, desc="Sent money (fee: 0.50 AUD)", cur="AUD")]
    r = reconcile(a, [row("TRANSFER-5", "2026-03-10", -30.50, cur="AUD")])
    assert r.matched == 2 and r.flags == []


def test_a_fee_row_on_both_sides_is_matched_once_each():
    a = [api("f", "FEE-CARD-2.1", -0.75), api("c", "CARD-2.2", -200.00, desc="Card (fee: 0.75 USD)")]
    r = reconcile(a, [row("FEE-CARD-2", "2026-03-10", -0.75), row("CARD-2", "2026-03-10", -200.00)])
    assert r.matched == 2 and r.flags == []


def test_rows_that_moved_no_money_are_not_flagged():
    r = reconcile(*money_moved([row("z", "2026-03-01", 0.0)], [row("x", "2026-03-02", -12.00, state="REVERTED")]))
    assert r.flags == []


def test_a_released_hold_is_marked_and_left_out_of_spend(db):
    for i, amount in (("CARD-7", 14.00), ("CARD-7#20260308140000", -14.00), ("CARD-8", -6.0), ("CARD-8#1", -20.0)):
        db.execute("INSERT INTO transactions (id, source, bank, timestamp, amount, currency, raw) "
                   "VALUES (?, '137103728_USD', 'Wise', '2026-03-08T00:00:00Z', ?, 'USD', '{}')", (i, amount))
    assert mark_reversed_holds(db, ["CARD-7", "CARD-8"]) == 2
    assert mark_reversed_holds(db, ["CARD-7"]) == 0
    spent = db.execute(f"SELECT SUM(amount) FROM transactions WHERE amount < 0 AND {moved_money()}").fetchone()[0]
    assert spent == -26.0


def _revolut(db, started, balance="150.00"):
    with patch("database.transaction.ingest.revolut.get_conn", return_value=db), \
         patch("database.transaction.ingest.revolut.convert_to_gbp", return_value=-8.0), \
         patch("database.transaction.ingest.revolut.get_closest_lat_lon_by_timestamp", return_value=(None, None)), \
         patch("database.transaction.ingest.revolut.get_place_id", return_value=1):
        from database.transaction.ingest.revolut import insert
        return insert(make_revolut_csv([{
            "Type": "TOPUP", "Started Date": started, "Amount": "150.00", "Currency": "GBP",
            "Description": "Payment from A FRIEND", "State": "COMPLETED", "Fee": "0.0", "Balance": balance}]))


def test_a_revolut_line_exported_in_another_timezone_is_not_added_twice(db):
    assert _revolut(db, "2026-03-01 16:00:13")[0] == 1
    assert _revolut(db, "2026-03-02 09:00:13") == (0, 0, 1, 0)
    assert _revolut(db, "2026-03-02 09:00:13", balance="300.00")[0] == 1      # a second top-up, not the same line
    assert row_count(db) == 2


WISE_HEADER = ["TransferWise ID", "Date", "Date Time", "Amount", "Currency", "Description", "Running Balance",
               "Total fees", "Transaction Type", "Transaction Details Type"]


def _wise(db, lines):
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=WISE_HEADER)
    writer.writeheader()
    for when, amount, balance in lines:
        writer.writerow({"TransferWise ID": "CARD-9", "Date": when[:10], "Date Time": when, "Amount": amount,
                         "Currency": "USD", "Description": "Card transaction of 25.00 USD issued by Bar",
                         "Running Balance": balance, "Total fees": "0.00", "Transaction Type": "DEBIT",
                         "Transaction Details Type": "CARD"})
    z = io.BytesIO()
    with zipfile.ZipFile(z, "w") as zf:
        zf.writestr("s.csv", buf.getvalue())
    with patch("database.transaction.ingest.wise.get_conn", return_value=db), \
         patch("database.transaction.ingest.wise.convert_to_gbp", return_value=-8.0), \
         patch("database.transaction.ingest.wise.get_closest_lat_lon_by_timestamp", return_value=(None, None)), \
         patch("database.transaction.ingest.wise.get_place_id", return_value=1):
        from database.transaction.ingest.wise import insert
        return insert(zipfile.ZipFile(z), "s.csv", "137103728_USD")


def test_a_tip_in_a_later_wise_export_is_added_and_the_first_part_is_not_doubled(db):
    base, tip = ("10-03-2026 13:00:00.000", "-20.00", "5.00"), ("11-03-2026 01:00:00.000", "-5.00", "0.00")
    _wise(db, [base])
    _wise(db, [tip, base])
    _wise(db, [tip, base])
    amounts = sorted(r[0] for r in db.execute("SELECT amount FROM transactions").fetchall())
    assert amounts == [-20.0, -5.0]
