"""
test_wise_insert.py — Tests for Wise insert() logic.
"""

import io
import zipfile
from unittest.mock import patch

import pytest

from conftest import db, row_count, make_wise_csv, make_wise_zip


def make_zf(csv_rows: list[dict], filename: str = "statement_137103719_GBP.csv"):
    csv_content = make_wise_csv(csv_rows)
    zip_bytes = make_wise_zip(filename, csv_content)
    return zipfile.ZipFile(io.BytesIO(zip_bytes)), filename


def run_insert(db, csv_rows, filename="statement_137103719_GBP.csv", source="137103719_GBP"):
    zf, fname = make_zf(csv_rows, filename)
    with patch("database.transaction.ingest.wise.get_conn", return_value=db), \
         patch("database.transaction.ingest.wise.convert_to_gbp", return_value=-8.0), \
         patch("database.transaction.ingest.wise.get_closest_lat_lon_by_timestamp", return_value=(None, None)), \
         patch("database.transaction.ingest.wise.get_place_id", return_value=1):
        from database.transaction.ingest.wise import insert
        return insert(zf, fname, source)


def test_happy_path_inserts_row(db):
    results, errors = run_insert(db, [{
        "TransferWise ID": "TW1",
        "Date Time": "05-02-2026 08:54:15.466",
        "Amount": "-10.00", "Currency": "GBP",
        "Description": "Coffee", "Transaction Details Type": "CARD", "Total fees": "0.10",
    }])
    assert errors == []
    assert results[0]["inserted"] == 1
    assert row_count(db) == 1


def test_deduplication_same_row_twice(db):
    row = {
        "TransferWise ID": "TW1",
        "Date Time": "05-02-2026 08:54:15.466",
        "Amount": "-10.00", "Currency": "GBP",
        "Description": "Coffee", "Transaction Details Type": "CARD", "Total fees": "0",
    }
    run_insert(db, [row])
    results, errors = run_insert(db, [row])
    assert errors == []
    assert results[0]["inserted"] == 0
    assert row_count(db) == 1


def test_empty_csv_returns_result_with_zero_inserted(db):
    results, errors = run_insert(db, [])
    assert errors == []
    assert row_count(db) == 0


def test_interest_rows_filtered_before_insert(db):
    """ACCRUAL_CHECKOUT rows are dropped in parse_wise_csv and never reach the DB."""
    results, errors = run_insert(db, [{
        "TransferWise ID": "TW99",
        "Date Time": "05-02-2026 08:54:15.466",
        "Amount": "1.00", "Currency": "GBP",
        "Description": "Interest", "Transaction Details Type": "ACCRUAL_CHECKOUT", "Total fees": "0",
    }])
    assert row_count(db) == 0


def test_multiple_rows_inserted(db):
    rows = [
        {"TransferWise ID": "TW1", "Date Time": "05-02-2026 08:54:15.466",
         "Amount": "-10.00", "Currency": "GBP", "Description": "Coffee",
         "Transaction Details Type": "CARD", "Total fees": "0"},
        {"TransferWise ID": "TW2", "Date Time": "06-02-2026 10:00:00.000",
         "Amount": "-50.00", "Currency": "GBP", "Description": "Supermarket",
         "Transaction Details Type": "CARD", "Total fees": "0"},
    ]
    results, errors = run_insert(db, rows)
    assert results[0]["inserted"] == 2
    assert row_count(db) == 2


def test_source_stored_correctly(db):
    run_insert(db, [{
        "TransferWise ID": "TW1",
        "Date Time": "05-02-2026 08:54:15.466",
        "Amount": "-10.00", "Currency": "GBP",
        "Description": "Coffee", "Transaction Details Type": "CARD", "Total fees": "0",
    }], source="137103719_GBP")
    row = db.execute("SELECT source FROM transactions").fetchone()
    assert row["source"] == "137103719_GBP"


def test_parsed_count_matches_inserted(db):
    rows = [
        {"TransferWise ID": "TW1", "Date Time": "05-02-2026 08:54:15.466",
         "Amount": "-10.00", "Currency": "GBP", "Description": "Coffee",
         "Transaction Details Type": "CARD", "Total fees": "0"},
        {"TransferWise ID": "TW2", "Date Time": "06-02-2026 10:00:00.000",
         "Amount": "-5.00", "Currency": "GBP", "Description": "Tea",
         "Transaction Details Type": "CARD", "Total fees": "0"},
    ]
    results, _ = run_insert(db, rows)
    assert results[0]["parsed"] == results[0]["inserted"] == 2


def test_returns_error_entry_for_bad_zip_file(db):
    """Passing a ZipFile with a filename that doesn't exist inside it should surface an error."""
    csv_content = make_wise_csv([])
    zip_bytes = make_wise_zip("statement_137103719_GBP.csv", csv_content)
    zf = zipfile.ZipFile(io.BytesIO(zip_bytes))
    with patch("database.transaction.ingest.wise.get_conn", return_value=db), \
         patch("database.transaction.ingest.wise.convert_to_gbp", return_value=-8.0):
        from database.transaction.ingest.wise import insert
        results, errors = insert(zf, "nonexistent_file.csv", "137103719_GBP")
    assert len(errors) == 1
    assert "nonexistent_file.csv" in errors[0]["file"]

# ---- an account that is not in WISE_SOURCE_MAP yet (it once raised a KeyError AFTER the rows were committed) ----

ROW = {"TransferWise ID": "TW500", "Date Time": "30-11-2026 00:39:00.000", "Amount": "-27.00", "Currency": "GBP",
       "Description": "Moved 27.00 GBP to GBP", "Transaction Details Type": "CONVERSION", "Total fees": "0"}
UNMAPPED = "999999999_GBP"


def test_unmapped_account_with_rows_is_ingested_without_an_error(db):
    results, errors = run_insert(db, [ROW], filename=f"statement_{UNMAPPED}_2026-11-01_2026-11-30.csv", source=UNMAPPED)
    assert errors == []
    assert results[0]["inserted"] == 1 and row_count(db) == 1


def test_unmapped_account_is_logged_as_unknown_not_as_an_error(db, caplog):
    import logging
    with caplog.at_level(logging.INFO, logger="database.transaction.ingest.wise"):
        run_insert(db, [ROW], filename=f"statement_{UNMAPPED}_2026-11-01_2026-11-30.csv", source=UNMAPPED)
    assert any("Inserting 1 transactions" in r.getMessage() and "Unknown Source" in r.getMessage() for r in caplog.records)
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]


def test_a_whole_upload_with_an_unmapped_account_reports_no_errors(db):
    import asyncio
    from conftest import make_wise_zip, make_wise_csv
    from upload.transaction import wise_upload
    name = f"statement_{UNMAPPED}_2026-11-01_2026-11-30.csv"
    contents = make_wise_zip(name, make_wise_csv([ROW]))
    with patch("database.transaction.ingest.wise.get_conn", return_value=db), \
         patch("database.transaction.ingest.wise.convert_to_gbp", return_value=-27.0), \
         patch("database.transaction.ingest.wise.get_closest_lat_lon_by_timestamp", return_value=(None, None)), \
         patch("database.transaction.ingest.wise.get_place_id", return_value=1), \
         patch.object(wise_upload, "send_notification") as notify:
        received, inserted, skipped, errors = asyncio.run(wise_upload.parse_wise_upload(contents))
    assert (received, inserted, errors) == (1, 1, [])
    assert "1 inserted" in notify.call_args.kwargs["body"]


def test_every_wise_account_key_looks_like_an_id_and_the_known_new_accounts_are_named():
    import re
    from upload.transaction.constants import WISE_SOURCE_MAP
    assert all(re.fullmatch(r"\d+_[A-Z]{3}", k) for k in WISE_SOURCE_MAP)
    assert WISE_SOURCE_MAP["162504410_GBP"] == "🇬🇧 Mum & Dad Memories"
    assert WISE_SOURCE_MAP["172682312_GBP"] == "🇦🇺 Melbourne Fund (🇬🇧)"
    assert WISE_SOURCE_MAP["172458071_FJD"] == "🇫🇯 FJD"
    assert len(set(WISE_SOURCE_MAP.values())) == len(WISE_SOURCE_MAP), "two accounts share a friendly name"
