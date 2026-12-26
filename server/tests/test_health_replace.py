"""A newer health upload replaces what is stored for the same metric and time span."""

import json
import sqlite3
from unittest.mock import patch

import pytest

from database.health import replace as R
from database.health.heart_rate.table import table as heart_rate_table
from database.health.sleep.table import table as sleep_table
from database.health.table import table as quantity_table
from scheduled_tasks import refresh_health
from upload.health import processing


@pytest.fixture
def db(tmp_path):
    path = tmp_path / "health.db"
    with patch("database.connection.DB_FILE", path), patch.object(refresh_health, "refresh") as refreshed:
        with sqlite3.connect(path) as conn:
            conn.execute("CREATE TABLE places (id INTEGER PRIMARY KEY)")
        for t in (quantity_table, heart_rate_table, sleep_table):
            t.init()
        conn = sqlite3.connect(path)
        yield conn, refreshed
        conn.close()


def upload(name, points, **kwargs):
    processing.handle_health_upload({"metrics": [{"name": name, "units": "u", "data": points}]}, **kwargs)


def hour(h, qty, source="Watch", minute=0, day=2):
    return {"date": f"2026-01-{day:02d} {h:02d}:{minute:02d}:00 +0000", "qty": qty, "source": source}


def stored(conn, metric="Step Count"):
    return conn.execute("SELECT substr(timestamp, 12, 5), value, source FROM health_quantity WHERE metric = ? "
                        "ORDER BY timestamp", (metric,)).fetchall()


def test_resent_hour_replaces_value_and_label(db):
    conn, _ = db
    upload("step_count", [hour(10, 100, "iPhone"), hour(11, 50)])
    upload("step_count", [hour(10, 140, "Watch|iPhone"), hour(11, 50)])
    assert sorted(stored(conn)) == [("10:00", 140.0, "Watch"), ("10:00", 140.0, "iPhone"), ("11:00", 50.0, "Watch")]


def test_same_upload_twice_writes_nothing(db):
    conn, refreshed = db
    upload("step_count", [hour(10, 100), hour(11, 50)])
    ids = conn.execute("SELECT id FROM health_quantity").fetchall()
    refreshed.reset_mock()
    upload("step_count", [hour(10, 100), hour(11, 50)])
    assert conn.execute("SELECT id FROM health_quantity").fetchall() == ids
    refreshed.assert_not_called()


def test_hourly_block_covers_offset_rows_and_leaves_other_hours(db):
    conn, _ = db
    upload("step_count", [hour(9, 5), hour(10, 30, minute=23), hour(10, 7, minute=41), hour(12, 9)])
    upload("step_count", [hour(10, 60)])
    assert [r[:2] for r in stored(conn)] == [("09:00", 5.0), ("10:00", 60.0), ("12:00", 9.0)]


def test_hourly_summary_clears_old_rows_in_the_hours_it_leaves_out(db):
    conn, _ = db
    upload("step_count", [hour(7, 1, minute=23), hour(9, 20, minute=23), hour(13, 3, minute=23)])
    upload("step_count", [hour(8, 10), hour(10, 30)])
    assert [r[:2] for r in stored(conn)] == [("07:20", 1.0), ("08:00", 10.0), ("10:00", 30.0), ("13:20", 3.0)]


def test_daily_figures_remove_nothing_in_between(db):
    conn, _ = db
    upload("step_count", [hour(10, 5), hour(11, 6)])
    upload("step_count", [hour(0, 900, day=2), hour(0, 800, day=3)])
    assert [r[:2] for r in stored(conn)] == [("00:00", 900.0), ("10:00", 5.0), ("11:00", 6.0), ("00:00", 800.0)]


def test_single_reading_replaces_only_its_bucket(db):
    conn, _ = db
    upload("step_count", [hour(10, 1), hour(10, 2, minute=7)])
    upload("step_count", [hour(10, 3, minute=7)])
    assert [r[:2] for r in stored(conn)] == [("10:00", 1.0), ("10:05", 3.0)]


@pytest.mark.parametrize("name, metric", [
    ("time_in_daylight", "Time in Daylight"), ("mindful_minutes", "Mindful Minutes"),
    ("swimming_distance", "Swimming Distance"), ("swimming_stroke_count", "Swimming Stroke Count"),
    ("cycling_distance", "Cycling Distance"),
])
def test_totals_are_added_up(db, name, metric):
    conn, _ = db
    upload(name, [hour(10, 1, minute=1), hour(10, 1, minute=2), hour(10, 1, minute=3)])
    assert [r[1] for r in stored(conn, metric)] == [3.0]


def test_heart_rate_replaces_whatever_the_source(db):
    conn, _ = db
    point = {"date": "2026-01-02 10:00:30 +0000", "Min": 50, "Avg": 60, "Max": 70}
    upload("heart_rate", [{**point, "source": "Watch"}])
    upload("heart_rate", [{**point, "Max": 90}])
    assert conn.execute("SELECT min_bpm, max_bpm, source FROM health_heart_rate").fetchall() == [(50.0, 90.0, None)]


def stage(start, end, value="Core", day=2):
    return {"startDate": f"2026-01-{day:02d} {start}:00 +0000", "endDate": f"2026-01-{day:02d} {end}:00 +0000",
            "value": value, "qty": 1.0, "source": "Watch"}


def nights(conn):
    return conn.execute("SELECT substr(start_ts, 12, 5), substr(end_ts, 12, 5), stage FROM health_sleep "
                        "ORDER BY start_ts").fetchall()


def test_revised_stages_replace_the_run_but_not_a_separate_nap(db):
    conn, _ = db
    upload("sleep_analysis", [stage("01:00", "02:00"), stage("02:00", "03:00", "Deep"), stage("14:00", "14:30")])
    upload("sleep_analysis", [stage("01:00", "01:30"), stage("01:30", "03:30", "REM")])
    assert nights(conn) == [("01:00", "01:30", "Core"), ("01:30", "03:30", "REM"), ("14:00", "14:30", "Core")]


def test_sleep_removed_by_review_stays_removed(db):
    conn, _ = db
    both = [stage("01:00", "03:00"), stage("01:10", "02:50", "Asleep")]
    upload("sleep_analysis", both)
    gone = dict(zip(("start_ts", "end_ts", "stage", "source"), conn.execute(
        "SELECT start_ts, end_ts, stage, source FROM health_sleep WHERE stage = 'Asleep'").fetchone()))
    conn.execute("DELETE FROM health_sleep WHERE stage = 'Asleep'")
    conn.execute("CREATE TABLE review_actions (after TEXT, undone_at TEXT)")
    conn.execute("INSERT INTO review_actions VALUES (?, NULL)",
                 (json.dumps({"ledger": {"table": "health_sleep", "deleted": [gone]}}),))
    conn.commit()
    upload("sleep_analysis", both)
    assert nights(conn) == [("01:00", "03:00", "Core")]


def test_another_set_of_tables_can_be_filled(db):
    conn, refreshed = db
    conn.execute("CREATE TABLE health_quantity_v2 AS SELECT * FROM health_quantity")
    upload("step_count", [hour(10, 100)], tables=R.HealthTables(quantity="health_quantity_v2"))
    assert stored(conn) == []
    assert conn.execute("SELECT value FROM health_quantity_v2").fetchall() == [(100.0,)]
    refreshed.assert_not_called()


def test_days_to_refresh_includes_the_nights_either_side(tmp_path):
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE daily_summary (date TEXT, utc_start TEXT, utc_end TEXT)")
    for d in range(1, 6):
        conn.execute("INSERT INTO daily_summary VALUES (?, ?, ?)",
                     (f"2026-01-0{d}", f"2026-01-0{d}T00:00:00Z", f"2026-01-0{d + 1}T00:00:00Z"))
    assert refresh_health.days_to_refresh(conn, {"2026-01-01T10:00:00Z"}, set()) == ["2026-01-01"]
    assert refresh_health.days_to_refresh(conn, set(), {"2026-01-03T23:00:00Z"}) == [
        "2026-01-02", "2026-01-03", "2026-01-04"]


def test_physical_effort_is_averaged_not_added_up(db):
    upload("physical_effort", [hour(9, 4.0), hour(9, 2.0, minute=1)])
    assert stored(db[0], "Physical Effort")[0][1] == 3.0
