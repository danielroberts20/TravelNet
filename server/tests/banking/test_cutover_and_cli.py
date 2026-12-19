"""The upload cutover for live accounts, the transactions schema upgrade, and the account CLI."""

import sqlite3
from datetime import date
from unittest.mock import patch

import pytest

from bank_fixtures import account, add_account
from banking import cli
from banking.cutover import LiveCutover
from database.transaction.table import _ADDED_COLUMNS, add_missing_columns


# --- LiveCutover --------------------------------------------------------------------------------------------------

def test_cutover_covers_a_live_accounts_source_and_currency_from_its_start(db):
    add_account(db, mode="live", bank="Revolut", source_label="revolut", start_date="2027-01-01")
    c = LiveCutover(db)
    assert bool(c)
    assert c.covers("revolut", "GBP", date(2027, 1, 1)) and c.covers("revolut", "gbp", date(2027, 3, 1))
    assert not c.covers("revolut", "GBP", date(2026, 12, 31))
    assert not c.covers("revolut", "USD", date(2027, 2, 1))      # another currency still comes from uploads
    assert not c.covers("wise", "GBP", date(2027, 2, 1))


def test_shadow_and_off_accounts_never_take_over(db):
    add_account(db, mode="shadow", bank="Revolut", source_label="revolut", start_date="2027-01-01")
    assert not LiveCutover(db)


def test_cutover_tolerates_a_database_without_bank_accounts():
    conn = sqlite3.connect(":memory:")
    assert not LiveCutover(conn)


def test_revolut_upload_skips_rows_a_live_account_owns(db):
    """End to end through the real Revolut ingest: the row on/after the cutover is skipped, the earlier one kept."""
    from database.transaction.ingest.revolut import insert

    add_account(db, mode="live", bank="Revolut", source_label="revolut", start_date="2027-01-01")
    csv_text = (
        "Type,Product,Started Date,Completed Date,Description,Amount,Fee,Currency,State,Balance\n"
        "CARD PAYMENT,Current,2026-12-31 10:00:00,2026-12-31 11:00:00,Before,-1.00,0,GBP,COMPLETED,10\n"
        "CARD PAYMENT,Current,2027-01-02 10:00:00,2027-01-02 11:00:00,After,-2.00,0,GBP,COMPLETED,8\n"
        "CARD PAYMENT,Current,2027-01-02 10:00:00,2027-01-02 11:00:00,Other currency,-3.00,0,USD,COMPLETED,7\n"
    )
    with patch("database.transaction.ingest.revolut.get_conn", return_value=db), \
         patch("database.transaction.ingest.revolut.convert_to_gbp", return_value=-1.0), \
         patch("database.transaction.ingest.revolut.get_closest_lat_lon_by_timestamp", return_value=(None, None)), \
         patch("database.transaction.ingest.revolut.get_place_id", return_value=None), \
         patch("database.transaction.ingest.revolut.get_col_entry", return_value=None), \
         patch("database.transaction.ingest.revolut.send_notification"):
        inserted, upgraded, skipped, errors = insert(csv_text)
    assert (inserted, skipped, errors) == (2, 1, 0)
    assert sorted(r[0] for r in db.execute("SELECT description FROM transactions")) == ["Before", "Other currency"]


# --- schema upgrade -----------------------------------------------------------------------------------------------

def test_an_older_transactions_table_gains_the_new_columns():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE transactions (id TEXT, source TEXT, currency TEXT, raw TEXT)")
    add_missing_columns(conn, "transactions", _ADDED_COLUMNS)
    add_missing_columns(conn, "transactions", _ADDED_COLUMNS)   # idempotent
    cols = [r[1] for r in conn.execute("PRAGMA table_info(transactions)")]
    assert {"provider", "external_id", "bank_code", "upstream_id", "brand_domain"} <= set(cols)


# --- CLI ----------------------------------------------------------------------------------------------------------

class _Conn:
    def __init__(self, conn):
        self._c = conn

    def close(self):
        pass

    def __getattr__(self, name):
        return getattr(self._c, name)

    def __enter__(self):
        return self._c.__enter__()

    def __exit__(self, *exc):
        return self._c.__exit__(*exc)


def _cli(db, *argv):
    with patch("banking.cli.get_conn", return_value=_Conn(db)):
        return cli.main(list(argv))


def test_list_prints_settings_not_money(db, capsys):
    add_account(db, mode="shadow")
    assert _cli(db, "list") == 0
    out = capsys.readouterr().out
    assert "mode=shadow" in out and "institution=Revolut" in out


def test_going_live_needs_its_settings(db, capsys):
    acc = add_account(db)
    assert _cli(db, "set", str(acc), "--mode", "live") == 1
    assert "Cannot go live" in capsys.readouterr().out
    assert account(db, acc)["mode"] == "off"
    assert _cli(db, "set", str(acc), "--mode", "live", "--bank", "Revolut", "--source-label", "revolut",
                "--start-date", "2027-01-01", "--coverage-source", "revolut") == 0
    acc_row = account(db, acc)
    assert (acc_row["mode"], acc_row["start_date"], acc_row["coverage_source"]) == ("live", "2027-01-01", "revolut")


def test_a_new_start_date_restarts_the_window_and_bad_dates_are_refused(db, capsys):
    acc = add_account(db, mode="shadow", synced_through="2027-01-15", start_date="2027-01-01")
    assert _cli(db, "set", str(acc), "--start-date", "01/02/2027") == 1
    assert _cli(db, "set", str(acc), "--start-date", "2027-02-01") == 0
    assert account(db, acc)["synced_through"] is None
    assert _cli(db, "set", str(acc), "--coverage-source", "") == 0      # "" clears
    assert account(db, acc)["coverage_source"] is None


def test_unknown_account(db, capsys):
    assert _cli(db, "set", "999", "--mode", "shadow") == 1


def test_invalid_mode_is_refused_by_the_database(db):
    with pytest.raises(sqlite3.IntegrityError):
        add_account(db, mode="sandbox")


def test_bank_accounts_are_never_pruned():
    from database import pruning
    assert "bank_accounts" in pruning.EXCLUDE_TABLES
