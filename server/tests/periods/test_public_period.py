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


# ---- the travel.yml mirror (step 6b) ------------------------------------------------------------------------------

def test_mirror_in_step_is_quiet(db):
    data = {"meta": {"trip_start": "2026-06-11", "trip_end": None}}
    assert stats.trip_mirror_drift(data, date(2026, 9, 1)) is None


def test_missing_mirror_keys_are_not_drift(db):
    assert stats.trip_mirror_drift({"meta": {}}, date(2026, 9, 1)) is None
    assert stats.trip_mirror_drift({}, date(2026, 9, 1)) is None


def test_start_drift_is_reported(db):
    msg = stats.trip_mirror_drift({"meta": {"trip_start": "2026-06-12"}}, date(2026, 9, 1))
    assert "meta.trip_start is 2026-06-12" in msg and "2026-06-11" in msg


def test_end_drift_is_reported_both_ways(db):
    assert "meta.trip_end is empty but the period says" not in (stats.trip_mirror_drift({"meta": {"trip_end": None}}, date(2026, 9, 1)) or "")
    with get_conn() as c:
        c.execute("UPDATE periods SET end_date = '2029-05-31'")
    assert "meta.trip_end is empty but the period says 2029-05-31" in stats.trip_mirror_drift({"meta": {"trip_end": None}}, date(2026, 9, 1))
    assert stats.trip_mirror_drift({"meta": {"trip_end": "2029-05-31"}}, date(2026, 9, 1)) is None


def test_no_period_no_verdict(tmp_path):
    with patch("config.general.COUNTRY_DEPARTURE_DATES", {}), patch("database.connection.DB_FILE", tmp_path / "x.db"):
        assert stats.trip_mirror_drift({"meta": {"trip_start": "2026-06-11"}}, date(2026, 9, 1)) is None


def test_the_shipped_travel_yml_is_in_step_with_the_seed():
    import yaml
    from pathlib import Path
    meta = yaml.safe_load((Path(__file__).resolve().parents[3] / "travel.yml").read_text())["meta"]
    assert meta["trip_start"] == "2026-06-11" and "trip_end" in meta and meta["trip_end"] is None
