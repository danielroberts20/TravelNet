"""test_public_period.py: step 6a, the public stats and widget read the travel period (additive `period` key)."""
from datetime import date, datetime
from unittest.mock import patch

import pytest

from database.connection import get_conn
from database.periods.table import PeriodRecord, PeriodsTable
from public import stats


@pytest.fixture
def db(tmp_path):
    with patch("database.connection.DB_FILE", tmp_path / "t.db"), \
         patch("config.general.COUNTRY_DEPARTURE_DATES", {"UK": datetime(2026, 6, 11)}):
        PeriodsTable().init()
        yield


def test_current_period(db):
    p = stats.period_summary(date(2026, 9, 1))
    assert p == {"state": "current", "start_date": "2026-06-11", "end_date": None, "days_in": 82, "days_until": None}


def test_next_period_before_the_start(db):
    p = stats.period_summary(date(2026, 6, 1))
    assert p["state"] == "next" and p["days_until"] == 10 and p["days_in"] is None


def test_finished_period(db):
    with get_conn() as c:
        c.execute("UPDATE periods SET end_date = '2029-05-31'")
    p = stats.period_summary(date(2030, 1, 1))
    assert p["state"] == "finished" and p["end_date"] == "2029-05-31" and p["days_in"] is None


def test_a_home_period_is_not_a_travel_period(db):
    with get_conn() as c:
        c.execute("UPDATE periods SET end_date = '2029-05-31'")
    PeriodsTable().insert(PeriodRecord("Home", "home", "2029-06-01"))
    p = stats.period_summary(date(2029, 7, 1))
    assert p["state"] == "finished"           # the travel period ended; the open home period does not count


def test_payload_hides_name_kind_country_and_timezone(db):
    p = stats.period_summary(date(2026, 9, 1))
    assert set(p) == {"state", "start_date", "end_date", "days_in", "days_until"}


def test_days_travelling_follows_the_period(db):
    data = {"legs": [{"actual": {"arrival": "2026-06-11"}}]}
    assert stats.get_days_travelling(data, date(2026, 9, 1)) == 82
    assert stats.get_days_travelling(data, date(2026, 6, 1)) == 0
    with get_conn() as c:
        c.execute("UPDATE periods SET end_date = '2026-12-31'")
    assert stats.get_days_travelling(data, date(2027, 6, 1)) == 203          # the whole length, no longer growing


def test_days_travelling_matches_the_old_rule_today(db):
    data = {"legs": [{"actual": {"arrival": "2026-06-11"}}]}
    today = date(2026, 12, 18)
    assert stats.get_days_travelling(data, today) == (today - date(2026, 6, 11)).days


def test_without_a_period_the_leg_rule_is_used(tmp_path):
    with patch("config.general.COUNTRY_DEPARTURE_DATES", {}), patch("database.connection.DB_FILE", tmp_path / "x.db"):
        data = {"legs": [{"actual": {"arrival": "2026-06-11"}}]}
        assert stats.period_summary(date(2026, 9, 1)) is None
        assert stats.get_days_travelling(data, date(2026, 9, 1)) == 82


def test_payloads_carry_the_period(db):
    with patch.object(stats, "_load_travel_yml", return_value={"legs": []}), \
         patch.object(stats, "get_db_stats", return_value={"gps_points": 1, "health_records": 1, "transactions": 1, "last_synced": None}):
        payload = stats.build_public_stats()
    assert payload["period"]["state"] == "current" and "days_travelling" in payload and "status" in payload
