"""test_home_timezone.py: step 5, the home timezone comes from the period instead of hard-coded Europe/London."""
import sqlite3
from datetime import datetime
from unittest.mock import patch

import pytest

from database.connection import get_conn
from database.periods import accessor
from database.periods.table import HOME_DEFAULT_TIMEZONE, PeriodRecord, PeriodsTable
from scheduled_tasks.daily_summary.base import get_date_context


@pytest.fixture
def db(tmp_path):
    with patch("database.connection.DB_FILE", tmp_path / "t.db"), \
         patch("config.general.COUNTRY_DEPARTURE_DATES", {"UK": datetime(2026, 6, 11)}):
        PeriodsTable().init()
        with get_conn() as c:
            c.execute("UPDATE periods SET end_date = '2029-05-31'")
            c.execute("CREATE TABLE transition_timezone (transitioned_at TEXT, from_tz TEXT, to_tz TEXT, from_offset TEXT, to_offset TEXT)")
        PeriodsTable().insert(PeriodRecord("Home", "home", "2029-06-01", home_country="AU", home_timezone="Australia/Sydney"))
        yield


def test_default_is_london(db):
    assert HOME_DEFAULT_TIMEZONE == "Europe/London"
    assert accessor.home_timezone(today="2027-01-01") == "Europe/London"


def test_follows_the_current_period(db):
    assert accessor.home_timezone(today="2029-06-02") == "Australia/Sydney"


def test_day_uses_its_own_period(db):
    assert accessor.home_timezone(day="2026-07-01") == "Europe/London"
    assert accessor.home_timezone(day="2029-07-01") == "Australia/Sydney"
    assert accessor.home_timezone(day="2020-01-01") == "Europe/London"      # before every period


def test_bad_or_missing_zone_falls_back(db):
    with get_conn() as c:
        c.execute("UPDATE periods SET home_timezone = 'Not/AZone' WHERE name = 'Home'")
    assert accessor.home_timezone(today="2029-06-02") == "Europe/London"
    with get_conn() as c:
        c.execute("UPDATE periods SET home_timezone = NULL WHERE name = 'Home'")
    assert accessor.home_timezone(today="2029-06-02") == "Europe/London"


def test_never_raises_without_a_database(tmp_path):
    with patch("database.connection.DB_FILE", tmp_path / "missing.db"), \
         patch("config.general.COUNTRY_DEPARTURE_DATES", {"UK": datetime(2026, 6, 11)}):
        assert accessor.home_timezone() == "Europe/London"


def test_pin_marker_resolves_and_names_pass_through(db):
    with patch.object(accessor, "home_timezone", return_value="Australia/Sydney"):
        assert accessor.resolve_timezone("home") == "Australia/Sydney"
    assert accessor.resolve_timezone("UTC") == "UTC"


def test_daily_summary_without_a_transition_uses_the_days_home_period(db):
    with get_conn() as c:
        ctx = get_date_context(c, "2029-07-01")
        assert ctx["timezone"] == "Australia/Sydney" and ctx["utc_offset"] == "+10:00"   # AEST in July
        winter = get_date_context(c, "2026-12-01")
        assert winter["timezone"] == "Europe/London" and winter["utc_offset"] == "+00:00"
        summer = get_date_context(c, "2026-07-01")
        assert summer["utc_offset"] == "+01:00"                  # the offset in force that day, not today's
        assert summer["utc_start"] == "2026-06-30T23:00:00Z"


def test_a_transition_row_still_wins(db):
    with get_conn() as c:
        c.execute("INSERT INTO transition_timezone VALUES ('2026-06-11T00:00:00Z', NULL, 'America/New_York', NULL, '-04:00')")
        assert get_date_context(c, "2026-07-01")["timezone"] == "America/New_York"


def test_pi_offset_follows_home(db):
    from metadata import crontab_tz
    with patch.object(accessor, "home_timezone", return_value="Asia/Kolkata"):
        assert crontab_tz.get_pi_utc_offset_minutes() == 330
