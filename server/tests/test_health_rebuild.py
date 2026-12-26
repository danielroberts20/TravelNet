"""The temporary second set of health tables: filled by its own route, never touching the live ones."""

import sqlite3
from unittest.mock import patch

import pytest

from database.health import rebuild
from database.health.heart_rate.table import table as heart_rate_table
from database.health.sleep.table import table as sleep_table
from database.health.table import table as quantity_table
from scheduled_tasks import refresh_health


@pytest.fixture
def db(tmp_path):
    path = tmp_path / "health.db"
    with patch("database.connection.DB_FILE", path), patch.object(refresh_health, "refresh") as refreshed:
        with sqlite3.connect(path) as conn:
            conn.execute("CREATE TABLE places (id INTEGER PRIMARY KEY)")
            conn.execute("CREATE TABLE daily_summary (date TEXT, utc_start TEXT, utc_end TEXT)")
        for t in (quantity_table, heart_rate_table, sleep_table):
            t.init()
        conn = sqlite3.connect(path)
        yield conn, refreshed
        conn.close()


def steps(*points):
    return {"metrics": [{"name": "step_count", "units": "count", "data": [
        {"date": f"2026-01-{day:02d} {hour:02d}:00:00 +0000", "qty": qty, "source": "Watch"} for day, hour, qty in points]}]}


def names(conn, kind):
    return {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = ? AND sql IS NOT NULL", (kind,))}


def test_tables_are_copies_of_the_live_ones(db):
    conn, _ = db
    rebuild.ensure_tables(conn)
    rebuild.ensure_tables(conn)     # a second time changes nothing
    for live, new in rebuild.PAIRS:
        assert new in names(conn, "table")
        columns = lambda t: conn.execute(f"PRAGMA table_info({t})").fetchall()
        assert columns(new) == columns(live)
        indexes = lambda t: len(conn.execute(f"PRAGMA index_list({t})").fetchall())
        assert indexes(new) == indexes(live)


def test_an_upload_fills_only_the_rebuild_tables(db):
    conn, refreshed = db
    rebuild.load(steps((2, 10, 100)))
    rebuild.load(steps((2, 10, 120)))       # sent again with a later figure
    assert conn.execute("SELECT value FROM health_quantity_rebuild").fetchall() == [(120.0,)]
    assert conn.execute("SELECT COUNT(*) FROM health_quantity").fetchone()[0] == 0
    refreshed.assert_not_called()


def test_compare_covers_only_the_days_filled_so_far(db):
    conn, _ = db
    from upload.health import processing

    processing.handle_health_upload(steps((2, 10, 100), (3, 10, 50), (9, 10, 7)))
    rebuild.load(steps((2, 10, 100), (3, 10, 80)))
    rows = rebuild.compare(conn)
    assert [(r["day"], r["old"], r["new"], r["differs"]) for r in rows] == [
        ("2026-01-02", 100.0, 100.0, False), ("2026-01-03", 50.0, 80.0, True)]
    assert rebuild.by_month(rows)[0]["different_days"] == 1
