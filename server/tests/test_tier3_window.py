"""
test_tier3_window.py
~~~~~~~~~~~~~~~~~~~~
Database side of tier 3 (database/location/noise/tier3.py), the location_unified_clean view and the flow task.

In-memory SQLite stands in for travel.db; get_conn is patched to hand it out.
"""

import math
import sqlite3
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

import pytest

from database.location.noise import tier3
from database.location.noise.table import table as noise_table
from database.location.track.table import table as track_table

LAT0, LON0 = -37.8, 144.97
KX = 111_320.0 * math.cos(math.radians(LAT0))
KY = 110_574.0
BASE = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


@pytest.fixture
def db():
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.executescript("""
        CREATE TABLE location_overland (
            id INTEGER PRIMARY KEY AUTOINCREMENT, device_id TEXT NOT NULL DEFAULT 'iphone', timestamp TEXT NOT NULL,
            latitude REAL NOT NULL, longitude REAL NOT NULL, altitude REAL, speed REAL, horizontal_accuracy REAL,
            motion TEXT, battery_level REAL, place_id INTEGER);
        CREATE TABLE location_shortcuts (
            id INTEGER PRIMARY KEY AUTOINCREMENT, timestamp TEXT NOT NULL, latitude REAL NOT NULL,
            longitude REAL NOT NULL, altitude REAL, device TEXT, battery INTEGER, place_id INTEGER);
        CREATE TABLE location_noise (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            overland_id INTEGER NOT NULL REFERENCES location_overland(id) ON DELETE CASCADE,
            tier INTEGER NOT NULL, reason TEXT NOT NULL,
            flagged_at TEXT NOT NULL DEFAULT(strftime('%Y-%m-%dT%H:%M:%SZ', 'now')));
        CREATE UNIQUE INDEX idx_noise_overland_id ON location_noise(overland_id);
        CREATE TABLE location_track_smoothed (
            overland_id INTEGER PRIMARY KEY REFERENCES location_overland(id) ON DELETE CASCADE,
            latitude REAL NOT NULL, longitude REAL NOT NULL, speed_ms REAL, snapped INTEGER NOT NULL DEFAULT 0,
            computed_at TEXT NOT NULL DEFAULT(strftime('%Y-%m-%dT%H:%M:%SZ', 'now')));
    """)
    return conn


@pytest.fixture(autouse=True)
def wired(db):
    """get_conn hands out the in-memory db everywhere tier3 and the table modules look for one."""
    getter = lambda read_only=False: db
    with patch("database.location.noise.tier3.get_conn", getter), \
         patch("database.location.noise.table.get_conn", getter), \
         patch("database.location.track.table.get_conn", getter), \
         patch.multiple("database.location.noise.tier3.general", TIER3_MODE="shadow", TIER3_CHI2=25.0,
                        TIER3_MIN_DEVIATION_M=40.0, TIER3_GAP_S=300, TIER3_RESET_AFTER=5, TIER3_REPROCESS_HOURS=48):
        yield


def add_walk(db, n=120, step=5, spike_at=None, start=BASE):
    """A steady walk east; optionally one fix thrown 400 m north. Returns the list of row ids."""
    ids = []
    for i in range(n):
        x, y = 1.4 * i * step, 0.0
        if i == spike_at:
            y = 400.0
        cur = db.execute(
            "INSERT INTO location_overland (timestamp, latitude, longitude, speed, horizontal_accuracy, motion) "
            "VALUES (?,?,?,?,?,?)",
            (iso(start + timedelta(seconds=i * step)), LAT0 + y / KY, LON0 + x / KX, 1.4, 5.0, '["walking"]'))
        ids.append(cur.lastrowid)
    db.commit()
    return ids


WINDOW = (iso(BASE), iso(BASE + timedelta(hours=1)))


class TestRunWindow:
    def test_shadow_counts_but_writes_no_flags_and_does_write_the_track(self, db):
        ids = add_walk(db, spike_at=60)
        res = tier3.run_window(*WINDOW, mode="shadow")
        assert res["flagged"] == 1 and res["flagged_ids"] == [ids[60]]
        assert db.execute("SELECT COUNT(*) FROM location_noise").fetchone()[0] == 0
        assert db.execute("SELECT COUNT(*) FROM location_track_smoothed").fetchone()[0] == len(ids) - 1
        assert db.execute("SELECT COUNT(*) FROM location_track_smoothed WHERE overland_id = ?", (ids[60],)).fetchone()[0] == 0

    def test_live_writes_tier3_flags(self, db):
        ids = add_walk(db, spike_at=60)
        tier3.run_window(*WINDOW, mode="live")
        rows = db.execute("SELECT overland_id, tier, reason FROM location_noise").fetchall()
        assert [tuple(r) for r in rows] == [(ids[60], 3, "kalman_gate")]

    def test_off_does_nothing(self, db):
        add_walk(db, spike_at=60)
        res = tier3.run_window(*WINDOW, mode="off")
        assert res["flagged"] == 0
        assert db.execute("SELECT COUNT(*) FROM location_track_smoothed").fetchone()[0] == 0

    def test_default_mode_comes_from_config(self, db):
        add_walk(db, spike_at=60)
        assert tier3.run_window(*WINDOW)["mode"] == "shadow"      # TIER3_MODE patched to shadow above

    def test_dry_run_writes_nothing(self, db):
        add_walk(db, spike_at=60)
        res = tier3.run_window(*WINDOW, mode="live", dry_run=True)
        assert res["flagged"] == 1
        assert db.execute("SELECT COUNT(*) FROM location_noise").fetchone()[0] == 0
        assert db.execute("SELECT COUNT(*) FROM location_track_smoothed").fetchone()[0] == 0

    def test_rerun_is_idempotent(self, db):
        add_walk(db, spike_at=60)
        tier3.run_window(*WINDOW, mode="live")
        first = db.execute("SELECT COUNT(*) FROM location_noise").fetchone()[0], \
            db.execute("SELECT COUNT(*) FROM location_track_smoothed").fetchone()[0]
        tier3.run_window(*WINDOW, mode="live")
        assert (db.execute("SELECT COUNT(*) FROM location_noise").fetchone()[0],
                db.execute("SELECT COUNT(*) FROM location_track_smoothed").fetchone()[0]) == first

    def test_live_rerun_clears_a_stale_tier3_flag_in_the_window(self, db):
        ids = add_walk(db)                       # clean walk: nothing should be flagged
        db.execute("INSERT INTO location_noise (overland_id, tier, reason) VALUES (?, 3, 'kalman_gate')", (ids[50],))
        db.commit()
        tier3.run_window(*WINDOW, mode="live")
        assert db.execute("SELECT COUNT(*) FROM location_noise").fetchone()[0] == 0

    def test_tier3_flags_outside_the_window_and_tiers_1_2_are_left_alone(self, db):
        ids = add_walk(db)
        later = add_walk(db, n=10, start=BASE + timedelta(days=3))
        db.execute("INSERT INTO location_noise (overland_id, tier, reason) VALUES (?, 3, 'kalman_gate')", (later[3],))
        db.execute("INSERT INTO location_noise (overland_id, tier, reason) VALUES (?, 1, 'accuracy_threshold')", (ids[5],))
        db.execute("INSERT INTO location_noise (overland_id, tier, reason) VALUES (?, 2, 'displacement_spike')", (ids[6],))
        db.commit()
        tier3.run_window(*WINDOW, mode="live")
        tiers = {r["overland_id"]: r["tier"] for r in db.execute("SELECT overland_id, tier FROM location_noise")}
        assert tiers == {later[3]: 3, ids[5]: 1, ids[6]: 2}

    def test_tier1_and_tier2_fixes_are_not_fed_to_the_filter_and_get_no_smoothed_row(self, db):
        ids = add_walk(db)
        db.execute("INSERT INTO location_noise (overland_id, tier, reason) VALUES (?, 1, 'accuracy_threshold')", (ids[5],))
        db.commit()
        tier3.run_window(*WINDOW, mode="shadow")
        assert db.execute("SELECT COUNT(*) FROM location_track_smoothed WHERE overland_id = ?", (ids[5],)).fetchone()[0] == 0

    def test_warmup_fixes_before_the_window_inform_but_are_not_written(self, db):
        add_walk(db, n=200)                                   # fixes from BASE
        start = iso(BASE + timedelta(seconds=500))            # window starts mid-walk
        res = tier3.run_window(start, iso(BASE + timedelta(hours=1)), mode="shadow")
        assert res["points"] == 200 - 100                     # 500 s / 5 s = 100 fixes sit before the window
        assert db.execute("SELECT COUNT(*) FROM location_track_smoothed").fetchone()[0] == 100

    def test_empty_window(self, db):
        assert tier3.run_window(*WINDOW, mode="live") == {"mode": "live", "points": 0, "flagged": 0, "smoothed": 0, "flagged_ids": []}


class TestBackfill:
    def test_chunks_cover_the_range_once(self, db):
        add_walk(db, n=100, start=BASE)
        add_walk(db, n=100, start=BASE + timedelta(days=1))
        total = tier3.backfill(iso(BASE), iso(BASE + timedelta(days=2)), step_hours=24, mode="shadow")
        assert total["points"] == 200 and total["smoothed"] == 200


class TestRecentWindow:
    def test_covers_the_configured_hours_up_to_now(self):
        now = datetime(2026, 12, 10, 4, 0, 0, tzinfo=timezone.utc)
        start, end = tier3.recent_window(now)
        assert start == "2026-12-08T04:00:00Z"
        assert end >= iso(now)


class TestUnifiedCleanView:
    def test_view_drops_flagged_overland_and_keeps_shortcuts_dedupe(self, db):
        ids = add_walk(db, n=5)
        db.execute("INSERT INTO location_noise (overland_id, tier, reason) VALUES (?, 3, 'kalman_gate')", (ids[2],))
        # one Shortcuts point near an Overland point (dropped as a duplicate), one far from any (kept)
        db.execute("INSERT INTO location_shortcuts (timestamp, latitude, longitude, device) VALUES (?,?,?,?)",
                   (iso(BASE + timedelta(seconds=10)), LAT0, LON0, "iphone"))
        db.execute("INSERT INTO location_shortcuts (timestamp, latitude, longitude, device) VALUES (?,?,?,?)",
                   (iso(BASE + timedelta(hours=5)), LAT0, LON0, "iphone"))
        db.commit()
        noise_table.init_unified_clean_view()
        rows = db.execute("SELECT source, source_id FROM location_unified_clean ORDER BY timestamp").fetchall()
        assert [(r["source"], r["source_id"]) for r in rows if r["source"] == "overland"] == [("overland", i) for i in ids if i != ids[2]]
        assert sum(1 for r in rows if r["source"] == "shortcuts") == 1

    def test_view_is_recreated_not_stacked(self, db):
        noise_table.init_unified_clean_view()
        noise_table.init_unified_clean_view()
        assert db.execute("SELECT COUNT(*) FROM sqlite_master WHERE name = 'location_unified_clean'").fetchone()[0] == 1

    def test_columns_match_location_unified(self, db):
        db.executescript("""CREATE VIEW location_unified AS SELECT 'overland' AS source, id AS source_id, timestamp,
            latitude, longitude, altitude, motion AS activity, battery_level AS battery, speed, device_id AS device,
            horizontal_accuracy AS accuracy, place_id FROM location_overland;""")
        noise_table.init_unified_clean_view()
        cols = lambda v: [r[1] for r in db.execute(f"PRAGMA table_info({v})")]
        assert cols("location_unified_clean") == cols("location_unified")


class TestTrackView:
    def test_location_track_joins_smoothed_to_raw(self, db):
        ids = add_walk(db, n=3)
        db.execute("INSERT INTO location_track_smoothed (overland_id, latitude, longitude, speed_ms, snapped) VALUES (?,?,?,?,?)",
                   (ids[1], LAT0, LON0, 0.0, 1))
        db.commit()
        track_table.init_view()
        row = db.execute("SELECT * FROM location_track").fetchone()
        assert row["overland_id"] == ids[1] and row["snapped"] == 1 and row["raw_longitude"] != row["longitude"]


class TestFlowTask:
    def test_tier3_failure_is_reported_not_raised(self):
        from scheduled_tasks import flag_location_noise as flow_mod
        with patch.object(flow_mod, "get_run_logger", return_value=MagicMock()), \
             patch.object(flow_mod, "run_window", side_effect=RuntimeError("boom")):
            res = flow_mod.flag_tier3_noise.fn()
        assert res["mode"] == "error" and "boom" in res["error"] and res["flagged"] == 0

    def test_tier3_result_drops_the_id_list(self):
        from scheduled_tasks import flag_location_noise as flow_mod
        fake = {"mode": "shadow", "points": 10, "flagged": 1, "smoothed": 9, "flagged_ids": [7]}
        with patch.object(flow_mod, "get_run_logger", return_value=MagicMock()), \
             patch.object(flow_mod, "run_window", return_value=dict(fake)):
            res = flow_mod.flag_tier3_noise.fn()
        assert "flagged_ids" not in res and res["flagged"] == 1
