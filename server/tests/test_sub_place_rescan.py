"""Nightly sub-place rescan: the per-visit plan, and that shadow writes nothing and a hand removal survives."""
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import sqlite3

import pytest

from database.location.sub_places import rescan as R
from database.location.visit_sub_place_status.table import table as status_table
from database.location.visit_sub_places.table import table as rows_table

T0 = datetime(2026, 1, 1, 10, tzinfo=timezone.utc)
CAFE = {"id": 1, "name": "cafe", "latitude": 0.0, "longitude": 0.0, "radius_m": 30}
M = 1 / 111_195   # degrees of latitude per metre


def at(mins):
    return (T0 + timedelta(minutes=mins)).strftime("%Y-%m-%dT%H:%M:%SZ")


def points(start, end, metres=0.0, accuracy=10):
    return [{"timestamp": at(m), "latitude": metres * M, "longitude": 0.0, "accuracy": accuracy}
            for m in range(start, end + 1)]


def row(row_id=7, sub=1, arrived=0, departed=20, source="auto", removed=False, reason=None, confidence=1.0):
    return {"id": row_id, "sub_place_id": sub, "arrived_at": at(arrived), "departed_at": at(departed),
            "source": source, "removed_at": at(99) if removed else None, "removed_reason": reason, "confidence": confidence}


def plan(pts, rows=(), subs=(CAFE,), departed=30):
    return R.plan_visit({"id": 5, "arrived_at": at(0), "departed_at": at(departed)}, list(subs), pts, list(rows),
                        min_dwell_mins=5, exit_tolerance_mins=3, max_accuracy_m=50, min_points=5, min_confidence=0.6)


def test_new_stretch_is_added_and_resolves_the_visit():
    p = plan(points(0, 20))
    assert p.add == [(1, at(0), at(20), 1.0)] and p.status == "resolved"


def test_unchanged_row_is_left_alone():
    assert not plan(points(0, 20), [row()]).changes_rows


def test_hand_removal_is_never_recreated_even_if_the_times_shift():
    p = plan(points(2, 25), [row(removed=True)])
    assert not p.changes_rows and p.status == "unknown"


@pytest.mark.parametrize("source", ["merge", "manual"])
def test_merge_and_manual_rows_are_not_duplicated_or_removed(source):
    p = plan(points(0, 20), [row(source=source)])
    assert not p.changes_rows and p.status == "resolved"


def test_stale_auto_row_is_removed_then_revived_when_it_matches_again():
    assert plan(points(0, 20, metres=500), [row()]).remove == [7]
    assert plan(points(0, 20), [row(removed=True, reason="rescan")]).revive == [(7, at(20), 1.0)]


def test_inaccurate_points_do_not_count_and_never_remove_anything():
    p = plan(points(0, 20, accuracy=80), [row()])
    assert not p.changes_rows and p.status == "resolved"
    assert plan(points(0, 20, accuracy=80)).reason == "too few accurate points"


def test_two_rivals_leave_the_visit_unsure_but_an_area_does_not_compete():
    twin = {**CAFE, "id": 2, "name": "bar"}
    p = plan(points(0, 20), subs=(CAFE, twin))
    assert not p.add and (p.status, p.reason) == ("unsure", "low confidence")
    camp = {**CAFE, "id": 3, "name": "camp", "radius_m": 195}
    assert len(plan(points(0, 20), subs=(CAFE, camp)).add) == 2


@pytest.mark.parametrize("pts, status", [
    (points(0, 30, metres=45), "unsure"),    # just outside the radius
    (points(0, 30, metres=500), "unknown"),
])
def test_status_without_a_match(pts, status):
    assert plan(pts).status == status


def test_points_hugging_the_edge_fall_back_to_the_parent_place():
    p = plan(points(0, 20, metres=29, accuracy=20))
    assert not p.add and (p.status, p.reason) == ("unsure", "low confidence")
    assert plan(points(0, 20, metres=10, accuracy=20)).add


def test_short_visit_is_not_flagged():
    assert plan(points(0, 3), departed=3).status == "n/a"


@pytest.fixture
def db(tmp_path):
    path = tmp_path / "t.db"

    def get_conn(read_only=False):
        conn = sqlite3.connect(path)
        conn.row_factory = sqlite3.Row
        return conn

    conn = get_conn()
    conn.executescript("""
        CREATE TABLE sub_places (id INTEGER PRIMARY KEY, known_place_id INTEGER, name TEXT, latitude REAL,
                                 longitude REAL, radius_m INTEGER, archived_at TEXT);
        CREATE TABLE place_visits (id INTEGER PRIMARY KEY, known_place_id INTEGER, arrived_at TEXT, departed_at TEXT);
        CREATE VIEW place_visits_cleaned AS SELECT * FROM place_visits;
        CREATE TABLE location_unified_clean (timestamp TEXT, latitude REAL, longitude REAL, accuracy REAL);
        INSERT INTO sub_places VALUES (1, 1, 'cafe', 0, 0, 30, NULL);
    """)
    conn.execute("INSERT INTO place_visits VALUES (5, 1, ?, ?)", (at(0), at(30)))
    conn.executemany("INSERT INTO location_unified_clean VALUES (:timestamp, :latitude, :longitude, :accuracy)",
                     points(0, 20))
    conn.commit()
    with patch("database.location.visit_sub_places.table.get_conn", get_conn), \
         patch("database.location.visit_sub_place_status.table.get_conn", get_conn), \
         patch.object(R, "get_conn", get_conn):
        rows_table.init()
        status_table.init()
        yield get_conn


def count(db, table):
    return db().execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


def test_shadow_writes_nothing(db):
    assert R.rescan("shadow")["add"] == 1
    assert count(db, "visit_sub_places") == 0 and count(db, "visit_sub_place_status") == 0


def test_live_is_idempotent_and_respects_a_hand_removal(db):
    assert R.rescan("live")["add"] == 1
    assert R.rescan("live")["visits_changed"] == 0
    assert rows_table.remove(1)
    assert R.rescan("live")["visits_changed"] == 0
    assert db().execute("SELECT status FROM visit_sub_place_status").fetchone()[0] == "unknown"


def test_dismissed_stays_dismissed(db):
    conn = db()
    conn.execute("UPDATE sub_places SET latitude = 1")
    conn.execute("INSERT INTO visit_sub_place_status VALUES (5, 'dismissed', NULL, ?)", (at(0),))
    conn.commit()
    assert R.rescan("live")["statuses"] == {"dismissed": 1}


def test_old_database_gains_the_removed_reason_column(db):
    conn = db()
    conn.executescript("ALTER TABLE visit_sub_places DROP COLUMN removed_reason")
    rows_table.init()
    assert "removed_reason" in {r[1] for r in db().execute("PRAGMA table_info(visit_sub_places)")}
