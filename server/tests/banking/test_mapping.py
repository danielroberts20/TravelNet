"""ProviderTransaction -> transactions row."""

import json
from datetime import date, datetime, timezone
from unittest.mock import patch

import pytest

from banking.mapping import flags, timestamp_for, to_row, transaction_detail
from banking.models import ProviderTransaction
from banking.sync import ROW_COLUMNS

ACCOUNT = {"id": 7, "institution": "Revolut", "bank": "Revolut", "source_label": "revolut", "currency": "GBP"}


def tx(**kw):
    base = dict(external_id="e1", booking_date=date(2027, 1, 18), transaction_date=date(2027, 1, 16), amount=-12.34,
                currency="GBP", description="Example Market Ltd", counterparty="Example Market",
                merchant="Example Market", merchant_category_code="5411", bank_transaction_code="PMNT-CCRD-POSD",
                raw={"id": "e1", "enrichment": {"category": "Groceries"}})
    base.update(kw)
    return ProviderTransaction(**base)


def test_row_has_exactly_the_transactions_columns(db):
    row = to_row(tx(), ACCOUNT, "endute", "END", db)
    assert set(row) == set(ROW_COLUMNS)
    table_cols = {r[1] for r in db.execute("PRAGMA table_info(transactions)")}
    assert set(row) == table_cols


def test_core_fields(db):
    row = to_row(tx(), ACCOUNT, "endute", "END", db)
    assert row["id"] == "END-e1" and row["external_id"] == "e1" and row["provider"] == "endute"
    assert (row["source"], row["bank"], row["currency"]) == ("revolut", "Revolut", "GBP")
    assert row["timestamp"] == "2027-01-16T12:00:00Z"        # noon UTC on the transaction date
    assert row["amount"] == -12.34 and row["amount_gbp"] == -12.34
    assert (row["transaction_type"], row["transaction_detail"], row["state"]) == ("DEBIT", "CARD_PAYMENT", "COMPLETED")
    assert (row["payee"], row["payer"], row["merchant"]) == ("Example Market", None, "Example Market")
    assert row["category"] is None                           # never the provider's category
    assert json.loads(row["raw"])["enrichment"]["category"] == "Groceries"   # it stays in raw


def test_money_in_names_the_payer(db):
    row = to_row(tx(amount=250.0, bank_transaction_code="PMNT-RCDT-ESCT"), ACCOUNT, "endute", "END", db)
    assert (row["transaction_type"], row["payer"], row["payee"], row["transaction_detail"]) == ("CREDIT", "Example Market", None, "TRANSFER")


def test_exact_time_is_used_when_the_provider_has_one(db):
    t = tx(occurred_at=datetime(2027, 1, 16, 9, 30, tzinfo=timezone.utc))
    assert timestamp_for(t) == "2027-01-16T09:30:00Z"
    with patch("banking.mapping.get_closest_lat_lon_by_timestamp", return_value=(1.0, 2.0)) as closest, \
         patch("banking.mapping.get_nearest_lat_lon_within_hours") as nearest:
        to_row(t, ACCOUNT, "endute", "END", db)
    closest.assert_called_once()
    nearest.assert_not_called()


def test_date_only_rows_use_the_nearest_fix_that_day(db):
    with patch("banking.mapping.get_nearest_lat_lon_within_hours", return_value=(1.0, 2.0)) as nearest, \
         patch("banking.mapping.get_place_id", return_value=42) as place:
        row = to_row(tx(), ACCOUNT, "endute", "END", db)
    nearest.assert_called_once()
    place.assert_called_once_with(1.0, 2.0, conn=db)
    assert row["place_id"] == 42


def test_cost_of_living_normalisation_and_missing_fx(db):
    with patch("banking.mapping.get_col_entry", return_value={"id": 3, "col_index": 50.0}), \
         patch("banking.mapping.get_uk_col_index", return_value=100.0):
        row = to_row(tx(), ACCOUNT, "endute", "END", db)
        assert row["col_id"] == 3 and row["amount_normalised"] == pytest.approx(-24.68)
        with patch("banking.mapping.convert_to_gbp", return_value=None):
            row = to_row(tx(), ACCOUNT, "endute", "END", db)
    assert row["amount_gbp"] is None and row["amount_normalised"] is None    # no crash when FX is missing


def test_without_a_source_label_the_row_is_labelled_by_provider_and_account(db):
    row = to_row(tx(), {"id": 9, "institution": "Wise", "currency": "USD"}, "endute", "END", db)
    assert (row["source"], row["bank"]) == ("endute_9", "Wise")


@pytest.mark.parametrize("code,mcc,expected", [
    ("PMNT-CCRD-POSD", None, "CARD_PAYMENT"),
    ("PMNT-ICDT-ESCT", None, "TRANSFER"),
    ("PMNT-RDDT-ESDD", None, "DIRECT_DEBIT"),
    ("PMNT-CWDL-ATMW", None, "ATM"),
    (None, "5812", "CARD_PAYMENT"),
    (None, None, None),
    ("garbage", None, None),
])
def test_transaction_detail(code, mcc, expected):
    assert transaction_detail(tx(bank_transaction_code=code, merchant_category_code=mcc)) == expected


@pytest.mark.parametrize("bank,description,expected", [
    ("Revolut", "To pocket Holiday", (1, 0)),
    ("Revolut", "Interest earned", (0, 1)),
    ("Revolut", "Example Market", (0, 0)),
    ("Wise", "Moved 20 USD to Travel", (1, 0)),
    ("Wise", "Wise service fee", (0, 1)),
    ("Up", "Interest", (0, 1)),
    ("Up", "To pocket", (0, 0)),          # another bank's keywords do not leak across
])
def test_internal_and_interest_flags_use_that_banks_keywords(bank, description, expected):
    assert flags(tx(description=description), {"bank": bank}) == expected


def test_own_name_marks_a_transfer_internal(db):
    with patch("database.transaction.ingest.util.SELF_NAMES", ["example owner"]):
        row = to_row(tx(counterparty="Example Owner", description="Transfer"), ACCOUNT, "endute", "END", db)
    assert row["is_internal"] == 1
