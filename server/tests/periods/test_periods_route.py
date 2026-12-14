"""test_periods_route.py — GET /upload/periods (step 4): read-only, token guarded, current + all periods."""
from datetime import datetime
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from auth import require_upload_token
from database.connection import get_conn
from database.periods.table import PeriodRecord, PeriodsTable
from upload.periods import router as periods_route


@pytest.fixture
def db(tmp_path):
    with patch("database.connection.DB_FILE", tmp_path / "t.db"), \
         patch("config.general.COUNTRY_DEPARTURE_DATES", {"UK": datetime(2026, 6, 11)}):
        PeriodsTable().init()
        yield


def _client(authed=True):
    app = FastAPI()
    app.include_router(periods_route.router, prefix="/upload/periods")
    if authed:
        app.dependency_overrides[require_upload_token] = lambda: None
    return TestClient(app)


def test_returns_current_and_all_periods(db):
    with get_conn() as c:
        c.execute("UPDATE periods SET end_date = '2029-05-31'")
    PeriodsTable().insert(PeriodRecord("Home", "home", "2029-06-01", journal_cadence="weekly", home_timezone="Europe/London"))
    body = _client().get("/upload/periods").json()
    assert [p["name"] for p in body["periods"]] == ["Travel", "Home"]
    assert body["periods"][1]["journal_cadence"] == "weekly"
    assert body["current"]["name"] in ("Travel", "Home")
    assert set(body["periods"][0]) >= {"id", "name", "kind", "start_date", "end_date", "home_timezone", "capture_mode"}


def test_one_seeded_period(db):
    body = _client().get("/upload/periods").json()
    assert body["current"]["id"] == 1 and body["current"]["start_date"] == "2026-06-11" and len(body["periods"]) == 1


def test_without_a_table_it_falls_back_to_the_setting(tmp_path):
    with patch("database.connection.DB_FILE", tmp_path / "missing.db"), \
         patch("config.general.COUNTRY_DEPARTURE_DATES", {"UK": datetime(2026, 6, 11)}):
        body = _client().get("/upload/periods").json()
    assert body["current"]["start_date"] == "2026-06-11" and body["current"]["id"] is None


def test_requires_the_upload_token(db):
    assert _client(authed=False).get("/upload/periods").status_code in (401, 403)


def test_read_only(db):
    assert _client().post("/upload/periods", json={}).status_code == 405
