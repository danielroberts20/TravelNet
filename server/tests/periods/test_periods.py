"""
test_periods.py — periods table, schema_version ledger and daily_summary.period_id
(step 1 of the long-term refactor). Uses a real SQLite file in tmp_path.
"""
from datetime import datetime
from unittest.mock import patch

import pytest

from database.connection import get_conn
from database.periods.table import PeriodRecord, PeriodsTable, period_id_for
from database.schema_version.table import CURRENT_SCHEMA_VERSION, SCHEMA_HISTORY, SchemaVersionTable
from database.summary.table import DailySummaryTable
from database.transition.timezone.table import table as tz_table
from scheduled_tasks.daily_summary.base import DATE_CONTEXT_COLUMNS, get_date_context


@pytest.fixture(autouse=True)
def db(tmp_path):
    with patch("database.connection.DB_FILE", tmp_path / "t.db"), \
         patch("config.general.COUNTRY_DEPARTURE_DATES", {"UK": datetime(2026, 6, 11)}):
        yield


def _add_summary_rows(*dates):
    with get_conn() as conn:
        conn.execute("PRAGMA foreign_keys = OFF")   # parent tables (places, known_places) are not created here
        for d in dates:
            conn.execute("INSERT INTO daily_summary (date) VALUES (?)", (d,))


class TestSeed:
    def test_seeds_one_travel_period_from_settings(self):
        t = PeriodsTable()
        t.init()
        with get_conn() as conn:
            rows = conn.execute("SELECT * FROM periods").fetchall()
        assert len(rows) == 1
        r = rows[0]
        assert (r["name"], r["kind"], r["start_date"], r["end_date"]) == ("Travel", "travel", "2026-06-11", None)
        assert (r["home_country"], r["home_timezone"], r["capture_mode"]) == ("GB", "Europe/London", "full")

    def test_init_twice_does_not_reseed(self):
        t = PeriodsTable()
        t.init()
        t.init()
        with get_conn() as conn:
            assert conn.execute("SELECT COUNT(*) FROM periods").fetchone()[0] == 1

    def test_does_not_reseed_after_rows_are_edited(self):
        t = PeriodsTable()
        t.init()
        with get_conn() as conn:
            conn.execute("UPDATE periods SET name = 'Trip 1'")
        t.init()
        with get_conn() as conn:
            assert conn.execute("SELECT COUNT(*) FROM periods").fetchone()[0] == 1

    def test_kind_is_constrained(self):
        t = PeriodsTable()
        t.init()
        with pytest.raises(Exception):
            t.insert(PeriodRecord("x", "holiday", "2027-01-01"))

    def test_insert_is_idempotent_and_returns_id(self):
        t = PeriodsTable()
        t.init()
        a = t.insert(PeriodRecord("Home", "home", "2029-06-01"))
        b = t.insert(PeriodRecord("Home", "home", "2029-06-01"))
        assert a == b


class TestSchemaVersion:
    def test_records_the_whole_history_once(self):
        t = SchemaVersionTable()
        t.init()
        t.init()
        with get_conn() as conn:
            rows = conn.execute("SELECT version FROM schema_version ORDER BY version").fetchall()
        assert [r["version"] for r in rows] == sorted(SCHEMA_HISTORY)
        assert t.current() == CURRENT_SCHEMA_VERSION

    def test_an_older_ledger_gains_only_the_missing_versions(self):
        t = SchemaVersionTable()
        t.init()
        with get_conn() as conn:
            conn.execute("DELETE FROM schema_version WHERE version = ?", (CURRENT_SCHEMA_VERSION,))
        t.init()
        assert t.current() == CURRENT_SCHEMA_VERSION


class TestDailySummaryPeriodId:
    def _init(self):
        PeriodsTable().init()
        DailySummaryTable().init()

    def test_column_added_and_init_is_idempotent(self):
        self._init()
        DailySummaryTable().init()
        with get_conn() as conn:
            cols = [r[1] for r in conn.execute("PRAGMA table_info(daily_summary)")]
        assert cols.count("period_id") == 1

    def test_backfill_fills_nulls_and_leaves_pre_period_days(self):
        self._init()
        _add_summary_rows("2026-06-10", "2026-06-11", "2026-12-14")
        assert PeriodsTable().backfill_daily_summary() == 2
        with get_conn() as conn:
            got = {r["date"]: r["period_id"] for r in conn.execute("SELECT date, period_id FROM daily_summary")}
        assert got == {"2026-06-10": None, "2026-06-11": 1, "2026-12-14": 1}
        assert PeriodsTable().backfill_daily_summary() == 0   # NULL pre-trip row has no period; nothing else to do

    def test_backfill_respects_two_periods(self):
        self._init()
        t = PeriodsTable()
        with get_conn() as conn:
            conn.execute("UPDATE periods SET end_date = '2029-05-31'")
        home = t.insert(PeriodRecord("Home", "home", "2029-06-01"))
        _add_summary_rows("2029-05-31", "2029-06-01")
        t.backfill_daily_summary()
        with get_conn() as conn:
            got = {r["date"]: r["period_id"] for r in conn.execute("SELECT date, period_id FROM daily_summary")}
        assert got == {"2029-05-31": 1, "2029-06-01": home}

    def test_period_id_for(self):
        self._init()
        with get_conn() as conn:
            assert period_id_for(conn, "2026-06-10") is None
            assert period_id_for(conn, "2026-06-11") == 1
            assert period_id_for(conn, "2030-01-01") == 1   # current period is open ended

    def test_period_id_for_without_periods_table_is_none(self):
        with get_conn() as conn:
            assert period_id_for(conn, "2026-06-11") is None

    def test_get_date_context_includes_period_id(self):
        self._init()
        tz_table.init()
        with get_conn() as conn:
            ctx = get_date_context(conn, "2026-07-01")
        assert ctx["period_id"] == 1
        assert "period_id" in DATE_CONTEXT_COLUMNS
