"""
test_transactions_completeness.py — Tests for the spend_complete logic in
scheduled_tasks/daily_summary/transactions.py.

Previously spend_complete was set unconditionally by the monthly backfill
flow once it finished running, regardless of whether an upload for that
month had ever happened — a month nobody uploaded and a genuine zero-spend
month were indistinguishable, and both got marked complete. It should now
be derived from upload_log: complete only once every required source has
an upload covering the date's calendar month.
"""

import sqlite3

import pytest

from scheduled_tasks.daily_summary.transactions import (
    REQUIRED_UPLOAD_SOURCES,
    _upload_coverage_predicate,
)

UPLOAD_LOG_DDL = """
CREATE TABLE upload_log (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    source        TEXT NOT NULL,
    period_start  TEXT NOT NULL,
    period_end    TEXT NOT NULL,
    row_count     INTEGER NOT NULL,
    inferred      INTEGER NOT NULL DEFAULT 0,
    uploaded_at   TEXT
);
"""


@pytest.fixture
def conn():
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    c.executescript(UPLOAD_LOG_DDL)
    return c


def _add_upload(conn, source, period_start, period_end, row_count=1):
    conn.execute(
        "INSERT INTO upload_log (source, period_start, period_end, row_count) VALUES (?, ?, ?, ?)",
        (source, period_start, period_end, row_count),
    )


def test_required_sources_are_revolut_wise_and_commbank():
    assert set(REQUIRED_UPLOAD_SOURCES) == {"revolut", "wise", "commbank"}


def test_incomplete_with_no_uploads(conn):
    assert _upload_coverage_predicate("2026-03-15", {}, conn) is False


def test_incomplete_when_only_one_source_covers(conn):
    _add_upload(conn, "revolut", "2026-03-01", "2026-03-31")
    assert _upload_coverage_predicate("2026-03-15", {}, conn) is False


def test_complete_when_all_sources_cover(conn):
    _add_upload(conn, "revolut", "2026-03-01", "2026-03-31")
    _add_upload(conn, "wise", "2026-03-01", "2026-03-31")
    _add_upload(conn, "commbank", "2026-03-01", "2026-03-31")
    assert _upload_coverage_predicate("2026-03-15", {}, conn) is True


def test_date_outside_any_uploaded_period_is_incomplete(conn):
    _add_upload(conn, "revolut", "2026-03-01", "2026-03-31")
    _add_upload(conn, "wise", "2026-03-01", "2026-03-31")
    _add_upload(conn, "commbank", "2026-03-01", "2026-03-31")
    assert _upload_coverage_predicate("2026-04-01", {}, conn) is False


def test_zero_row_count_upload_still_counts_as_coverage(conn):
    """A confirmed-empty upload (row_count = 0) still proves the month was
    checked — distinguishing a genuine zero-spend month from one nobody
    uploaded yet."""
    _add_upload(conn, "revolut", "2026-03-01", "2026-03-31", row_count=0)
    _add_upload(conn, "wise", "2026-03-01", "2026-03-31", row_count=0)
    _add_upload(conn, "commbank", "2026-03-01", "2026-03-31", row_count=0)
    assert _upload_coverage_predicate("2026-03-15", {}, conn) is True


def test_boundary_dates_are_covered(conn):
    _add_upload(conn, "revolut", "2026-03-01", "2026-03-31")
    _add_upload(conn, "wise", "2026-03-01", "2026-03-31")
    _add_upload(conn, "commbank", "2026-03-01", "2026-03-31")
    assert _upload_coverage_predicate("2026-03-01", {}, conn) is True
    assert _upload_coverage_predicate("2026-03-31", {}, conn) is True


def test_commbank_not_required_before_account_opened(conn):
    """Dates before the CommBank account existed only need revolut + wise."""
    _add_upload(conn, "revolut", "2026-03-01", "2026-03-31")
    _add_upload(conn, "wise", "2026-03-01", "2026-03-31")
    assert _upload_coverage_predicate("2026-03-15", {}, conn) is True


def test_commbank_required_from_account_opened(conn):
    _add_upload(conn, "revolut", "2026-09-01", "2026-09-30")
    _add_upload(conn, "wise", "2026-09-01", "2026-09-30")
    assert _upload_coverage_predicate("2026-09-15", {}, conn) is False
    _add_upload(conn, "commbank", "2026-09-01", "2026-09-30")
    assert _upload_coverage_predicate("2026-09-15", {}, conn) is True


# --- live bank API accounts (banking/) ------------------------------------------------------------------------

from unittest.mock import patch

from database.banking.accounts import _DDL as BANK_ACCOUNTS_DDL


@pytest.fixture
def bank_conn(conn):
    conn.execute(BANK_ACCOUNTS_DDL)
    return conn


def _live(conn, external_id, coverage_source, start_date, synced_through=None, end_date=None, mode="live"):
    conn.execute(
        """INSERT INTO bank_accounts (provider, external_id, currency, mode, bank, source_label, coverage_source,
                                      start_date, end_date, synced_through)
           VALUES ('endute', ?, 'GBP', ?, 'Bank', 'label', ?, ?, ?, ?)""",
        (external_id, mode, coverage_source, start_date, end_date, synced_through),
    )


def _uploads(conn, month_start, month_end, sources=("revolut", "wise", "commbank")):
    for s in sources:
        _add_upload(conn, s, month_start, month_end)


def test_without_bank_accounts_table_uploads_alone_decide(conn):
    _uploads(conn, "2027-01-01", "2027-01-31")
    assert _upload_coverage_predicate("2027-01-15", {}, conn) is True


def test_a_live_account_replaces_its_sources_upload_from_the_start_date(bank_conn):
    _uploads(bank_conn, "2027-01-01", "2027-01-31")
    _live(bank_conn, "a", "revolut", "2027-01-10", synced_through="2027-01-12")
    assert _upload_coverage_predicate("2027-01-09", {}, bank_conn) is True    # before cutover: the upload counts
    assert _upload_coverage_predicate("2027-01-12", {}, bank_conn) is True    # synced
    assert _upload_coverage_predicate("2027-01-13", {}, bank_conn) is False   # not synced yet, upload ignored


def test_every_live_account_behind_a_source_must_be_synced(bank_conn):
    _uploads(bank_conn, "2027-01-01", "2027-01-31", sources=("wise", "commbank"))
    _live(bank_conn, "gbp", "revolut", "2027-01-01", synced_through="2027-01-20")
    _live(bank_conn, "usd", "revolut", "2027-01-01", synced_through="2027-01-05")
    assert _upload_coverage_predicate("2027-01-05", {}, bank_conn) is True
    assert _upload_coverage_predicate("2027-01-06", {}, bank_conn) is False


def test_a_bank_with_no_upload_path_becomes_required_once_live(bank_conn):
    _uploads(bank_conn, "2027-02-01", "2027-02-28")
    _live(bank_conn, "up", "up", "2027-02-10", synced_through="2027-02-11")
    assert _upload_coverage_predicate("2027-02-09", {}, bank_conn) is True    # not required before its start
    assert _upload_coverage_predicate("2027-02-11", {}, bank_conn) is True
    assert _upload_coverage_predicate("2027-02-12", {}, bank_conn) is False


def test_shadow_accounts_and_accounts_without_coverage_source_change_nothing(bank_conn):
    _uploads(bank_conn, "2027-01-01", "2027-01-31")
    _live(bank_conn, "s", "revolut", "2027-01-01", mode="shadow")
    _live(bank_conn, "n", None, "2027-01-01")
    assert _upload_coverage_predicate("2027-01-15", {}, bank_conn) is True


def test_a_closed_live_account_stops_being_required(bank_conn):
    _uploads(bank_conn, "2027-03-01", "2027-03-31")
    _live(bank_conn, "bnz", "bnz", "2027-01-01", synced_through="2027-03-05", end_date="2027-03-05")
    assert _upload_coverage_predicate("2027-03-20", {}, bank_conn) is True


def test_a_closed_upload_source_stops_being_required(conn):
    _uploads(conn, "2027-05-01", "2027-05-31", sources=("revolut", "wise"))
    assert _upload_coverage_predicate("2027-05-15", {}, conn) is False
    with patch.dict("scheduled_tasks.daily_summary.transactions.UPLOAD_SOURCE_END_DATES", {"commbank": "2027-04-30"}):
        assert _upload_coverage_predicate("2027-05-15", {}, conn) is True
