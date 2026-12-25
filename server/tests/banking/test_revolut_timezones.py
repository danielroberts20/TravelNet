"""Revolut writes the phone's local time; the importer and the one-off correction turn it back into UTC."""
import json
from datetime import datetime, timezone
from unittest.mock import patch
from zoneinfo import ZoneInfo

import pytest

from database.migrations.fix_revolut_timezones import correct, plan
from database.transaction import manual
from database.transaction.ingest.export_zone import phone_timezone, to_utc
from database.transaction.ingest.revolut import _generate_id, insert

HEADER = "Type,Product,Started Date,Completed Date,Description,Amount,Fee,Currency,State,Balance\n"
JULY = datetime(2026, 7, 2, 13, 0, tzinfo=timezone.utc)


def line(started, description="Copper Kettle", balance=10):
    return f"CARD PAYMENT,Current,{started},{started},{description},-4.00,0,GBP,COMPLETED,{balance}\n"


def fix(db, timestamp, zone):
    place = db.execute("INSERT INTO places (timezone) VALUES (?)", (zone,)).lastrowid
    db.execute("INSERT INTO location_unified_clean VALUES (?, ?)", (timestamp, place))


@pytest.fixture
def phone(db):
    db.execute(manual._DDL)
    db.execute("CREATE TABLE IF NOT EXISTS places (id INTEGER PRIMARY KEY, timezone TEXT)")
    db.execute("CREATE TABLE IF NOT EXISTS location_unified_clean (timestamp TEXT, place_id INTEGER)")
    fix(db, "2026-07-02T12:59:00Z", "America/New_York")
    return db


def run(db, csv_text, exported_at=JULY):
    base = "database.transaction.ingest.revolut."
    with patch(base + "get_conn", return_value=db), patch(base + "convert_to_gbp", return_value=-3.0), \
         patch(base + "get_closest_lat_lon_by_timestamp", return_value=(None, None)), patch(base + "get_place_id", return_value=None), \
         patch(base + "get_col_entry", return_value=None), patch(base + "send_notification"):
        return insert(csv_text, exported_at=exported_at)


def stored(db):
    return [r[0] for r in db.execute("SELECT timestamp FROM transactions ORDER BY timestamp")]


def test_statement_times_are_converted_from_the_phones_zone():
    assert to_utc("2026-07-01 20:30:00", ZoneInfo("America/New_York")) == "2026-07-02T00:30:00Z"
    assert to_utc("2026-10-02 09:00:00", ZoneInfo("Australia/Melbourne")) == "2026-10-01T23:00:00Z"
    assert to_utc("2026-10-10 09:00:00", ZoneInfo("Australia/Melbourne")) == "2026-10-09T22:00:00Z"   # after the clocks move


def test_the_zone_is_that_of_the_last_fix_before_the_export(phone):
    fix(phone, "2026-08-01T00:00:00Z", "Australia/Melbourne")
    assert phone_timezone(phone, JULY).key == "America/New_York"
    assert phone_timezone(phone, datetime(2026, 8, 2, tzinfo=timezone.utc)).key == "Australia/Melbourne"


def test_an_upload_stores_utc_and_the_same_line_from_another_zone_is_not_added_twice(phone):
    assert run(phone, HEADER + line("2026-07-01 20:30:00"))[0] == 1
    assert stored(phone) == ["2026-07-02T00:30:00Z"]
    fix(phone, "2026-09-01T00:00:00Z", "America/Los_Angeles")
    again = run(phone, HEADER + line("2026-07-01 17:30:00"), datetime(2026, 9, 1, 1, tzinfo=timezone.utc))
    assert again[0] == 0 and stored(phone) == ["2026-07-02T00:30:00Z"]


def test_the_correction_plans_only_wrong_rows_and_reads_the_exports_zone(phone, tmp_path):
    row = {"Started Date": "2026-07-01 20:30:00", "Amount": "-4.00", "Currency": "GBP", "Description": "Copper Kettle"}
    (tmp_path / "2026-07-02_13-00-00.csv").write_text(HEADER + line(row["Started Date"]))
    phone.execute("INSERT INTO transactions (id, source, bank, currency, amount, timestamp, raw) VALUES (?, 'revolut', 'Revolut', 'GBP', -4, ?, ?)",
                  (_generate_id(row), "2026-07-01T20:30:00Z", json.dumps(row)))
    changes, counts, used = plan(phone, tmp_path)
    assert [(c["old"], c["new"]) for c in changes] == [("2026-07-01T20:30:00Z", "2026-07-02T00:30:00Z")]
    assert used["2026-07-02_13-00-00.csv"] == {"zone": "America/New_York", "rows": 1, "changed": 1}
    phone.execute("UPDATE transactions SET timestamp = '2026-07-02T00:30:00Z'")
    assert plan(phone, tmp_path)[0] == []


def test_the_correction_moves_the_place_and_cost_of_living_with_the_time(phone):
    phone.execute("INSERT INTO transactions (id, source, bank, currency, amount, amount_gbp, timestamp, place_id, col_id, raw) "
                  "VALUES ('REV-1', 'revolut', 'Revolut', 'USD', -10, -8, '2026-07-01T20:30:00Z', 1, 1, '{}')")
    base = "database.migrations.fix_revolut_timezones."
    change = {"table": "transactions", "id": "REV-1", "currency": "USD", "source": "revolut", "new": "2026-07-02T00:30:00Z"}
    with patch(base + "get_uk_col_index", return_value=60.0), patch(base + "get_closest_lat_lon_by_timestamp", return_value=(1.0, 2.0)), \
         patch(base + "get_place_id", return_value=7), patch(base + "get_col_entry", return_value={"id": 3, "col_index": 120.0}):
        correct(phone, [change])
    row = phone.execute("SELECT timestamp, place_id, col_id, amount_normalised, amount_gbp FROM transactions WHERE id = 'REV-1'").fetchone()
    assert tuple(row) == ("2026-07-02T00:30:00Z", 7, 3, -4.0, -8)
