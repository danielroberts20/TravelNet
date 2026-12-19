"""The 15-minute transaction look-back and the 5-minute noise restart use the stored T...Z format correctly."""
import sqlite3

import pytest

from database.transaction.ingest.util import get_closest_lat_lon_by_timestamp


@pytest.fixture
def cur():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute("CREATE TABLE location_unified (timestamp TEXT, latitude REAL, longitude REAL)")
    conn.execute("CREATE VIEW location_unified_clean AS SELECT * FROM location_unified")
    yield conn.cursor()
    conn.close()


def put(cur, ts, lat=1.0):
    cur.execute("INSERT INTO location_unified VALUES (?, ?, 2.0)", (ts, lat))


def test_a_point_hours_earlier_the_same_day_is_not_in_the_15_minute_window(cur):
    put(cur, "2026-12-01T03:00:00Z")
    assert get_closest_lat_lon_by_timestamp(cur, "2026-12-01T13:00:00Z") == (None, None)


def test_a_point_5_minutes_before_midnight_is_found_just_after_it(cur):
    put(cur, "2026-12-01T23:55:00Z", lat=7.0)
    assert get_closest_lat_lon_by_timestamp(cur, "2026-12-02T00:03:00Z") == (7.0, 2.0)


def test_boundary_is_inclusive_and_just_outside_is_not(cur):
    put(cur, "2026-12-01T12:45:00Z", lat=5.0)
    assert get_closest_lat_lon_by_timestamp(cur, "2026-12-01T13:00:00Z") == (5.0, 2.0)
    assert get_closest_lat_lon_by_timestamp(cur, "2026-12-01T13:00:01Z") == (None, None)
