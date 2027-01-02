"""A stored zone offset goes stale at a daylight saving change; local times come from the zone name."""
import sqlite3

import pytest

from database.review.ml_journey_mode import local_time
from ml.features.common import Days
from scheduled_tasks.daily_summary.base import get_date_context


@pytest.fixture
def conn(monkeypatch):
    monkeypatch.setattr("scheduled_tasks.daily_summary.base.period_id_for", lambda conn, day: None)
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.execute("CREATE TABLE transition_timezone (transitioned_at TEXT, to_tz TEXT, to_offset TEXT)")
    db.execute("INSERT INTO transition_timezone VALUES (\x272026-09-11T01:52:12Z\x27, \x27Australia/Melbourne\x27, \x27+10:00\x27)")
    return db


@pytest.mark.parametrize("day, offset", [("2026-10-03", "+10:00"), ("2026-10-04", "+11:00"), ("2026-10-09", "+11:00"),
                                         ("2027-04-04", "+10:00")])
def test_day_offset_follows_daylight_saving(conn, day, offset):
    assert get_date_context(conn, day)["utc_offset"] == offset


@pytest.mark.parametrize("utc, wall", [("2026-10-03T15:59:00Z", "04 01:59"), ("2026-10-03T16:00:00Z", "04 03:00"),
                                       ("2026-10-09T00:20:22Z", "09 11:20")])
def test_local_time_is_right_either_side_of_the_change(conn, utc, wall):
    assert f"{local_time(Days(conn), utc):%d %H:%M}" == wall
