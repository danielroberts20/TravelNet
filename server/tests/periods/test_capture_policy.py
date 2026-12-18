"""test_capture_policy.py: step 7a, a period's capture mode sets what the checks expect from each source."""
import sqlite3
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from auth import require_upload_token
from config import general
from database.connection import get_conn
from database.periods import capture
from database.periods.table import PeriodRecord, PeriodsTable
from upload.periods import router as periods_route


@pytest.fixture
def db(tmp_path):
    with patch("database.connection.DB_FILE", tmp_path / "t.db"), \
         patch("config.general.COUNTRY_DEPARTURE_DATES", {"UK": datetime(2026, 6, 11)}):
        PeriodsTable().init()
        with get_conn() as c:
            c.execute("UPDATE periods SET end_date = '2029-05-31'")
        PeriodsTable().insert(PeriodRecord("Home", "home", "2029-06-01", capture_mode="light"))
        yield


def test_full_is_exactly_the_settings():
    p = capture.policy_for_mode("full")
    assert (p.mode, p.overland_points_per_hour, p.shortcuts_interval_minutes, p.health_stale_hours) == \
        ("full", float(general.EXPECTED_POINTS_PER_HOUR), 30, float(general.HEALTH_UPLOAD_STALE_HOURS))


def test_light_keeps_overland_and_relaxes_the_rest():
    full, light = capture.policy_for_mode("full"), capture.policy_for_mode("light")
    assert light.overland_points_per_hour == full.overland_points_per_hour       # Overland is kept at full rate
    assert light.shortcuts_interval_minutes == 60
    assert light.health_stale_hours == max(full.health_stale_hours, 168)


def test_light_never_tightens_a_longer_setting():
    with patch.object(general, "HEALTH_UPLOAD_STALE_HOURS", 500):
        assert capture.policy_for_mode("light").health_stale_hours == 500


@pytest.mark.parametrize("mode", [None, "", "  ", "Lite", "off", "FULL"])
def test_unknown_or_empty_mode_is_full(mode):
    assert capture.policy_for_mode(mode).mode == "full"


def test_mode_is_case_insensitive():
    assert capture.policy_for_mode(" Light ").mode == "light"


def test_the_days_own_period_decides(db):
    assert capture.capture_policy_for("2026-07-01").mode == "full"
    assert capture.capture_policy_for("2029-07-01").mode == "light"
    assert capture.capture_policy_for("2020-01-01").mode == "full"                # before every period


def test_without_a_day_the_current_period_decides(db):
    with patch("database.periods.accessor._today", return_value="2029-07-01"):
        assert capture.capture_policy_for().mode == "light"


def test_unreadable_database_is_full(tmp_path):
    with patch("database.connection.DB_FILE", tmp_path / "missing.db"), \
         patch("config.general.COUNTRY_DEPARTURE_DATES", {"UK": datetime(2026, 6, 11)}):
        assert capture.capture_policy_for("2026-07-01").mode == "full"


def test_coverage_denominator_follows_the_mode(db):
    from scheduled_tasks.daily_summary.location import _movement
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript("""
        CREATE TABLE location_unified (timestamp TEXT); CREATE TABLE location_overland_cleaned (timestamp TEXT);
        CREATE TABLE location_unified_clean (timestamp TEXT, place_id INTEGER); CREATE TABLE flights (departed_at TEXT, arrived_at TEXT);
        CREATE TABLE known_places (first_seen TEXT, deleted_at TEXT);
    """)
    ctx = {"date": "2026-07-01", "utc_start": "2026-07-01T00:00:00Z", "utc_end": "2026-07-02T00:00:00Z"}
    conn.executemany("INSERT INTO location_overland_cleaned VALUES (?)", [("2026-07-01T12:00:00Z",)] * 540)
    with patch("scheduled_tasks.daily_summary.location.WAKING_HOURS", 18):
        full = _movement(conn, ctx)["overland_coverage_pct"]                         # 540 / (18 * 60) = 50%
        assert full == 50.0
        with patch.object(capture, "capture_policy_for", return_value=capture.CapturePolicy("light", 30.0, 60, 168.0)), \
             patch("scheduled_tasks.daily_summary.location.capture_policy_for", return_value=capture.CapturePolicy("light", 30.0, 60, 168.0)):
            assert _movement(conn, ctx)["overland_coverage_pct"] == 100.0            # a lower expected rate: same points, higher share


def test_the_health_check_reads_the_policy():
    src = (Path(__file__).resolve().parents[2] / "app" / "scheduled_tasks" / "check_health_gaps.py").read_text()
    assert "capture_policy_for().health_stale_hours" in src and "> HEALTH_UPLOAD_STALE_HOURS" not in src


def _client():
    app = FastAPI()
    app.include_router(periods_route.router, prefix="/upload/periods")
    app.dependency_overrides[require_upload_token] = lambda: None
    return TestClient(app)


def test_route_reports_the_current_mode(db):
    with patch("database.periods.accessor._today", return_value="2029-07-01"):
        body = _client().get("/upload/periods/capture-policy").json()
    assert body["mode"] == "light" and body["policy"]["shortcuts_interval_minutes"] == 60 and body["period_id"] == 2


def test_route_requires_the_token(db):
    app = FastAPI()
    app.include_router(periods_route.router, prefix="/upload/periods")
    assert TestClient(app).get("/upload/periods/capture-policy").status_code in (401, 403)
