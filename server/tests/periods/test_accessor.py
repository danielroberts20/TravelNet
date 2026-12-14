"""
test_accessor.py — the periods accessor and the TRAVEL_START_DATE wrapper (step 2 of the
long-term refactor). Uses a real SQLite file in tmp_path.
"""
from datetime import datetime
from unittest.mock import patch

import pytest

from config import general
from database.connection import get_conn
from database.periods import accessor
from database.periods.table import PeriodRecord, PeriodsTable


@pytest.fixture(autouse=True)
def db(tmp_path):
    with patch("database.connection.DB_FILE", tmp_path / "t.db"), \
         patch("config.general.COUNTRY_DEPARTURE_DATES", {"UK": datetime(2026, 6, 11)}):
        yield


def _seeded():
    t = PeriodsTable()
    t.init()
    return t


class TestFallbackWithoutTable:
    def test_list_falls_back_to_the_setting(self):
        ps = accessor.list_periods()
        assert [(p.id, p.kind, p.start_date, p.end_date) for p in ps] == [(None, "travel", "2026-06-11", None)]

    def test_current_and_start_date_follow_the_setting(self):
        assert accessor.get_current_period().start_date == "2026-06-11"
        assert accessor.travel_start_datetime() == datetime(2026, 6, 11)

    def test_no_table_and_no_setting_gives_none(self):
        with patch("config.general.COUNTRY_DEPARTURE_DATES", {}):
            assert accessor.get_current_period() is None
            assert accessor.travel_start_datetime() is None
            assert accessor.period_for("2026-07-01") is None


class TestWithPeriods:
    def test_seeded_table_is_used(self):
        _seeded()
        ps = accessor.list_periods()
        assert [p.id for p in ps] == [1]
        assert accessor.get_period(1).name == "Travel"
        assert accessor.get_period(99) is None

    def test_period_for_dates(self):
        t = _seeded()
        with get_conn() as conn:
            conn.execute("UPDATE periods SET end_date = '2029-05-31'")
        home = t.insert(PeriodRecord("Home", "home", "2029-06-01", home_timezone="Europe/London"))
        assert accessor.period_for("2026-06-10") is None
        assert accessor.period_for("2026-06-11").id == 1
        assert accessor.period_for("2029-05-31").id == 1
        assert accessor.period_for("2029-06-01").id == home

    def test_current_period_is_the_one_containing_today(self):
        t = _seeded()
        with get_conn() as conn:
            conn.execute("UPDATE periods SET end_date = '2029-05-31'")
        home = t.insert(PeriodRecord("Home", "home", "2029-06-01"))
        assert accessor.get_current_period(today="2027-01-01").id == 1
        assert accessor.get_current_period(today="2030-01-01").id == home

    def test_before_the_first_start_the_upcoming_period_is_current(self):
        _seeded()
        assert accessor.get_current_period(today="2026-05-01").id == 1

    def test_after_everything_ended_the_last_one_is_current(self):
        _seeded()
        with get_conn() as conn:
            conn.execute("UPDATE periods SET end_date = '2027-01-01'")
        assert accessor.get_current_period(today="2030-01-01").id == 1

    def test_kind_filter_keeps_the_trip_start_when_home_is_current(self):
        t = _seeded()
        with get_conn() as conn:
            conn.execute("UPDATE periods SET end_date = '2029-05-31'")
        t.insert(PeriodRecord("Home", "home", "2029-06-01"))
        with patch.object(accessor, "_today", return_value="2030-01-01"):
            assert accessor.get_current_period().kind == "home"
            assert accessor.get_current_period(kind="travel").kind == "travel"
            assert accessor.travel_start_datetime() == datetime(2026, 6, 11)

    def test_accepts_an_open_connection(self):
        _seeded()
        with get_conn() as conn:
            assert accessor.get_current_period(conn).id == 1


class TestTravelStartDateWrapper:
    def test_module_attribute_reads_the_current_travel_period(self):
        _seeded()
        with get_conn() as conn:
            conn.execute("UPDATE periods SET start_date = '2026-07-01'")
        assert general.TRAVEL_START_DATE == datetime(2026, 7, 1)
        assert general.TRAVEL_START_DATE_TIMESTAMP == int(datetime(2026, 7, 1).timestamp())

    def test_from_import_works(self):
        from config.general import TRAVEL_START_DATE
        assert TRAVEL_START_DATE == datetime(2026, 6, 11)

    def test_patching_the_constant_still_wins_and_is_undone(self):
        with patch.object(general, "TRAVEL_START_DATE", datetime(2030, 1, 1)):
            assert general.TRAVEL_START_DATE == datetime(2030, 1, 1)
        assert general.TRAVEL_START_DATE == datetime(2026, 6, 11)

    def test_unknown_attribute_still_raises(self):
        with pytest.raises(AttributeError):
            general.NOT_A_SETTING


class TestSync:
    def test_changing_the_setting_moves_the_seeded_period(self):
        _seeded()
        with patch("config.general.COUNTRY_DEPARTURE_DATES", {"UK": datetime(2026, 6, 20)}):
            assert accessor.sync_travel_start_from_settings() is True
            assert general.TRAVEL_START_DATE == datetime(2026, 6, 20)
            assert accessor.sync_travel_start_from_settings() is False

    def test_no_change_writes_nothing(self):
        _seeded()
        assert accessor.sync_travel_start_from_settings() is False

    def test_other_periods_are_left_alone(self):
        t = _seeded()
        t.insert(PeriodRecord("Home", "home", "2029-06-01"))
        t.insert(PeriodRecord("Second trip", "travel", "2030-01-01"))
        with patch("config.general.COUNTRY_DEPARTURE_DATES", {"UK": datetime(2026, 6, 20)}):
            accessor.sync_travel_start_from_settings()
        starts = {p.name: p.start_date for p in accessor.list_periods()}
        assert starts == {"Travel": "2026-06-20", "Home": "2029-06-01", "Second trip": "2030-01-01"}

    def test_without_a_table_it_is_a_quiet_no(self):
        assert accessor.sync_travel_start_from_settings() is False

    def test_refresh_derived_never_raises(self):
        with patch("database.periods.accessor.sync_travel_start_from_settings", side_effect=RuntimeError("boom")):
            general._refresh_derived()
