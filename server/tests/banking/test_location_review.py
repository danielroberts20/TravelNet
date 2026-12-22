"""
Review kinds ``suspicious_jump`` and ``unnamed_place`` (location): the explanations, their suggestions, links and read-only
actions, and the scans explaining new items. In-memory database from the real DDL.
"""

import sqlite3
from datetime import datetime, timezone

import pytest

from bank_fixtures import queue_tables
from database.review import location_scan, service
from database.review.queue import table as queue

SCHEMA = """
CREATE TABLE places (id INTEGER PRIMARY KEY, locality TEXT, city TEXT, suburb TEXT, country TEXT);
CREATE TABLE known_places (id INTEGER PRIMARY KEY, label TEXT, latitude REAL, longitude REAL, place_id INTEGER,
    visit_count INTEGER DEFAULT 0, total_time_mins INTEGER DEFAULT 0, last_visited TEXT, deleted_at TEXT, merged_into INTEGER);
CREATE TABLE location_overland (id INTEGER PRIMARY KEY, timestamp TEXT, latitude REAL, longitude REAL);
CREATE TABLE location_noise (id INTEGER PRIMARY KEY, overland_id INTEGER);
CREATE TABLE flights (id INTEGER PRIMARY KEY, departed_at TEXT, arrived_at TEXT);
INSERT INTO places VALUES (1, 'St Kilda', NULL, NULL, 'Australia');
"""
MEL, SYD = (-37.81, 144.96), (-33.87, 151.21)
DAY = "2026-12-20"


@pytest.fixture
def db():
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    queue_tables(c)
    c.executescript(SCHEMA)
    c.commit()
    return c


def fix(db, fid, hhmm, where):
    db.execute("INSERT INTO location_overland (id, timestamp, latitude, longitude) VALUES (?,?,?,?)", (fid, f"{DAY}T{hhmm}:00Z", *where))
    db.commit()


def jump_item(db, fid=2):
    item = queue.add("location", "suspicious_jump", str(fid), "GPS jumped", {"overland_id": fid, "timestamp": f"{DAY}T10:05:00Z",
                     "from_timestamp": f"{DAY}T10:00:00Z", "distance_km": 713.0, "speed_kmh": 8556}, conn=db)
    db.commit()
    return item


def test_a_single_bad_fix_is_explained_and_dismissed_as_bad_fix(db):
    fix(db, 1, "10:00", MEL)
    fix(db, 2, "10:05", SYD)                    # the jump
    fix(db, 3, "10:10", MEL)                    # back where it was
    item = jump_item(db)
    ex = service.annotate(db, item)
    assert ex["cause"]["code"] == "isolated_fix" and ex["suggestion"]["action"] == "dismiss"
    assert ex["suggestion"]["params"] == {"reason": "bad_fix"} and ex["suggestion"]["confidence"] == "high"
    assert [r[0] for r in ex["evidence"]["table"]["rows"]] == ["Fix before", "This fix", "Fix after"]
    assert ex["links"] == [{"label": "View on the map", "to": f"/location/live?date={DAY}"}]
    assert [a["id"] for a in ex["actions"]] == ["dismiss", "snooze", "ask_later"] and ex["severity"] is None
    service.perform(db, item, "dismiss", {"reason": "bad_fix"})
    assert db.execute("SELECT status, resolution FROM review_queue WHERE id = ?", (item,)).fetchone()[0] == "dismissed"
    assert db.execute("SELECT COUNT(*) FROM location_overland").fetchone()[0] == 3          # nothing else was touched


def test_fixes_that_stay_at_the_new_spot_mean_real_movement_left_to_a_person(db):
    fix(db, 1, "10:00", MEL)
    fix(db, 2, "10:05", SYD)
    fix(db, 3, "10:10", SYD)
    ex = service.annotate(db, jump_item(db))
    assert ex["cause"]["code"] == "moved" and ex["suggestion"]["action"] == "ask_later"
    assert "real_travel" in next(a for a in ex["actions"] if a["id"] == "dismiss")["reasons"]


def test_too_few_later_fixes_suggests_waiting(db):
    fix(db, 1, "10:00", MEL)
    fix(db, 2, "10:05", SYD)
    ex = service.annotate(db, jump_item(db))
    assert ex["cause"]["code"] == "unknown" and ex["suggestion"] == {
        "action": "snooze", "confidence": "low", "code": "too_recent", "reason": ex["suggestion"]["reason"], "params": {"until": "1d"}}


def test_new_dismiss_reasons_are_accepted_and_unknown_ones_are_not(db):
    fix(db, 1, "10:00", MEL)
    fix(db, 2, "10:05", SYD)
    item = jump_item(db)
    with pytest.raises(ValueError):
        service.perform(db, item, "dismiss", {"reason": "nonsense"})
    service.perform(db, item, "dismiss", {"reason": "real_travel"})


def place(db, pid, visits, minutes, label=None):
    db.execute("INSERT INTO known_places (id, label, latitude, longitude, place_id, visit_count, total_time_mins, last_visited) "
               "VALUES (?,?,?,?,1,?,?, '2026-12-17T10:00:00Z')", (pid, label, -37.86, 144.98, visits, minutes))
    db.commit()


def test_a_short_single_stop_is_probably_not_a_place_worth_naming(db):
    place(db, 5, 1, 8)
    out = location_scan.scan_unnamed_places(db)
    assert out["raised"] == 1
    row = db.execute("SELECT explanation, suggested_action FROM review_queue WHERE kind = 'unnamed_place'").fetchone()
    assert row["explanation"] and row["suggested_action"] == "dismiss"            # the scan explained it as it raised it
    ex = service.annotate(db, db.execute("SELECT id FROM review_queue").fetchone()[0])
    assert ex["cause"]["code"] == "passing" and ex["suggestion"]["params"] == {"reason": "not_a_place"}
    assert ex["links"] == [{"label": "Name it…", "to": "/location/places?place=5"}]
    assert ex["headline"] == "A place you visited near St Kilda has no name."
    assert ex["evidence"]["table"]["rows"][0] == ["Visits", "1"]


def test_a_place_visited_often_is_worth_naming(db):
    place(db, 6, 5, 240)
    location_scan.scan_unnamed_places(db)
    ex = service.annotate(db, db.execute("SELECT id FROM review_queue").fetchone()[0])
    assert ex["cause"]["code"] == "worth_naming" and ex["suggestion"]["action"] == "ask_later"


def test_a_jump_raised_by_the_scan_is_explained_and_backfill_covers_both_kinds(db):
    fix(db, 1, "10:00", MEL)
    fix(db, 2, "10:05", SYD)
    fix(db, 3, "10:10", MEL)
    place(db, 5, 1, 8)
    now = datetime(2026, 12, 21, tzinfo=timezone.utc)
    assert location_scan.scan_jumps(db, now=now)["raised"] == 2          # out to Sydney and back: one bad fix, two jumps
    location_scan.scan_unnamed_places(db)
    rows = db.execute("SELECT kind, suggested_action, group_key FROM review_queue ORDER BY id").fetchall()
    assert [tuple(r) for r in rows] == [("suspicious_jump", "dismiss", "suspicious_jump|isolated_fix"),
                                        ("suspicious_jump", "dismiss", "suspicious_jump|return_leg"),     # recognised as the return leg
                                        ("unnamed_place", "dismiss", "unnamed_place|passing")]
    db.execute("UPDATE review_queue SET explanation = NULL, suggested_action = NULL")
    db.commit()
    assert service.backfill(db)["explained"] == 3
