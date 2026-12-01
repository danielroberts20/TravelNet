"""TN-024: the Overland/Shortcuts dedupe must compare timestamps in one format (T...Z), not 'T...Z' vs 'YYYY-MM-DD HH:MM:SS'."""
import re
import sqlite3
from pathlib import Path
from unittest.mock import patch

import pytest

from database.location import table as loc_table
from database.location import nearest_place

SCHEMA = """
CREATE TABLE location_overland (id INTEGER PRIMARY KEY, timestamp TEXT NOT NULL, latitude REAL, longitude REAL,
    altitude REAL, motion TEXT, battery_level REAL, speed REAL, device_id TEXT, horizontal_accuracy REAL, place_id INTEGER);
CREATE INDEX idx_o_ts ON location_overland(timestamp);
CREATE TABLE location_shortcuts (id INTEGER PRIMARY KEY, timestamp TEXT NOT NULL, latitude REAL, longitude REAL,
    altitude REAL, battery REAL, device TEXT, place_id INTEGER);
"""


@pytest.fixture
def db():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA)
    with patch.object(loc_table, "get_conn", lambda *a, **k: conn):
        loc_table.table.init_unified_view()
    yield conn
    conn.close()


def add(conn, table, ts):
    cols = "(timestamp, latitude, longitude)"
    conn.execute(f"INSERT INTO {table} {cols} VALUES (?, 1.0, 2.0)", (ts,))
    conn.commit()


def shortcuts_in_view(conn):
    return [r[0] for r in conn.execute("SELECT timestamp FROM location_unified WHERE source = 'shortcuts' ORDER BY timestamp")]


def test_shortcuts_point_within_3_minutes_of_an_overland_point_is_left_out(db):
    add(db, "location_overland", "2026-12-01T13:30:00Z")
    add(db, "location_shortcuts", "2026-12-01T13:32:59Z")
    add(db, "location_shortcuts", "2026-12-01T13:27:00Z")           # exactly 3 min earlier: inside
    assert shortcuts_in_view(db) == []


def test_shortcuts_point_just_outside_3_minutes_is_kept(db):
    add(db, "location_overland", "2026-12-01T13:30:00Z")
    add(db, "location_shortcuts", "2026-12-01T13:33:01Z")
    add(db, "location_shortcuts", "2026-12-01T13:26:59Z")
    assert shortcuts_in_view(db) == ["2026-12-01T13:26:59Z", "2026-12-01T13:33:01Z"]


def test_across_midnight_the_right_points_are_matched(db):
    add(db, "location_overland", "2026-12-01T23:59:00Z")
    add(db, "location_shortcuts", "2026-12-02T00:01:00Z")           # 2 min later, next day: duplicate
    add(db, "location_shortcuts", "2026-12-02T09:00:00Z")           # next morning: not a duplicate
    assert shortcuts_in_view(db) == ["2026-12-02T09:00:00Z"]


def test_an_overland_point_the_day_before_does_not_swallow_a_whole_day_of_shortcuts(db):
    """With the old 'T' vs ' ' comparison, one early point matched every shortcuts point later the same day."""
    add(db, "location_overland", "2026-12-01T00:10:00Z")
    for h in (6, 12, 18):
        add(db, "location_shortcuts", f"2026-12-01T{h:02d}:00:00Z")
    assert len(shortcuts_in_view(db)) == 3


def test_overland_rows_are_never_filtered_and_nothing_is_deleted(db):
    add(db, "location_overland", "2026-12-01T13:30:00Z")
    add(db, "location_shortcuts", "2026-12-01T13:31:00Z")
    assert db.execute("SELECT COUNT(*) FROM location_unified WHERE source = 'overland'").fetchone()[0] == 1
    assert db.execute("SELECT COUNT(*) FROM location_shortcuts").fetchone()[0] == 1      # still stored


def test_init_replaces_an_old_definition_and_is_repeatable(db):
    db.execute("DROP VIEW location_unified")
    db.execute("CREATE VIEW location_unified AS SELECT 'old' AS source, 0 AS source_id, '' AS timestamp, 0 AS latitude, "
               "0 AS longitude, 0 AS altitude, NULL AS activity, 0 AS battery, 0 AS speed, '' AS device, 0 AS accuracy, 0 AS place_id")
    for _ in range(2):
        with patch.object(loc_table, "get_conn", lambda *a, **k: db):
            loc_table.table.init_unified_view()
    sql = db.execute("SELECT sql FROM sqlite_master WHERE name = 'location_unified'").fetchone()[0]
    assert "strftime(" in sql and "'old'" not in sql


# --- the other copies of the rule must stay identical ---

WINDOW = re.compile(r"strftime\('%Y-%m-%dT%H:%M:%SZ', s\.timestamp, '([-+]3) minutes'\)")


def test_view_and_fast_path_use_the_same_window():
    view_sql = Path(loc_table.__file__).read_text()
    fast_sql = nearest_place.NEAREST_PLACE_RANGE_SQL
    assert sorted(WINDOW.findall(view_sql)) == ["+3", "-3"]
    assert sorted(WINDOW.findall(fast_sql)) == ["+3", "-3"]
    assert "datetime(s.timestamp" not in view_sql and "datetime(s.timestamp" not in fast_sql


def test_nearest_place_fast_path_agrees_with_the_view_on_a_duplicate(db):

    db.execute("INSERT INTO location_overland (timestamp, latitude, longitude, place_id) VALUES ('2026-12-01T13:30:00Z', 1, 2, 11)")
    db.execute("INSERT INTO location_shortcuts (timestamp, latitude, longitude, place_id) VALUES ('2026-12-01T13:31:00Z', 1, 2, 22)")
    db.commit()
    fast = nearest_place.nearest_place_id(db, "2026-12-01T13:31:00Z", 600)
    slow = db.execute(nearest_place.NEAREST_PLACE_VIEW_SQL, {"ts": "2026-12-01T13:31:00Z", "window_s": 600}).fetchone()["place_id"]
    assert fast == slow == 11          # the duplicate shortcuts point (place 22) is ignored by both
