"""
Review kind ``sleep_overlap`` (health): the explanation of an overlapping-sleep night, the one action that writes
(remove_duplicates: snapshot first, only the later copy of each near-identical pair, Undo puts the rows back), and the scan
explaining a new item. In-memory database built from the real DDL.
"""

import sqlite3
from unittest.mock import MagicMock

import pytest

from bank_fixtures import queue_tables
from database.review import bulk, health_scan, rules, service
from database.review.queue import table as queue
from database.review.registry import Conflict

SLEEP = """CREATE TABLE health_sleep (id INTEGER PRIMARY KEY, start_ts TEXT NOT NULL, end_ts TEXT NOT NULL, stage TEXT NOT NULL,
    duration_hr REAL NOT NULL, source TEXT, place_id INTEGER, created_at TEXT NOT NULL DEFAULT '2026-12-20T00:00:00Z',
    UNIQUE(start_ts, stage, source))"""
NIGHT = "2026-12-17"


@pytest.fixture
def db():
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    queue_tables(c)
    c.execute(SLEEP)
    c.commit()
    return c


def rec(db, stage, start, end, source="Watch"):
    cur = db.execute("INSERT INTO health_sleep (start_ts, end_ts, stage, duration_hr, source) VALUES (?, ?, ?, 1, ?)",
                     (f"{NIGHT}T{start}Z", f"{NIGHT}T{end}Z", stage, source))
    db.commit()
    return cur.lastrowid


def raise_item(db, night=NIGHT):
    item = queue.add("health", "sleep_overlap", night, f"Overlapping sleep records on {night}", {"night": night}, conn=db)
    db.commit()
    return item


def test_two_copies_of_the_same_stage_are_a_duplicate_with_a_high_confidence_fix(db):
    rec(db, "Core", "19:54:30", "20:35:39")
    rec(db, "Core", "19:55:00", "20:35:39")
    ex = service.annotate(db, raise_item(db))
    assert ex["cause"]["code"] == "duplicate_records" and ex["suggestion"]["action"] == "remove_duplicates"
    assert ex["suggestion"]["confidence"] == "high" and ex["severity"] is None
    assert [a["id"] for a in ex["actions"]] == ["remove_duplicates", "dismiss", "snooze", "ask_later"]
    assert ex["actions"][0]["confirm"] is True and "1 near-identical pair" in ex["actions"][0]["consequence"]
    assert ex["evidence"]["table"]["rows"][0][3] == "same record twice" and ex["evidence"]["table"]["rows"][0][2] == "40.7"
    assert "41 min would be counted twice" in ex["headline"]


def test_stage_handover_is_not_a_duplicate_and_has_no_removal(db):
    rec(db, "REM", "20:35:00", "21:14:00")
    rec(db, "Core", "21:00:00", "22:00:00")                  # 14 min overlap between different stages
    rec(db, "Deep", "22:30:00", "23:30:00")
    rec(db, "Core", "23:00:00", "23:20:00")                  # another 20 min: total 34, under an hour
    ex = service.annotate(db, raise_item(db))
    assert ex["cause"]["code"] == "stage_overlap"
    assert "remove_duplicates" not in [a["id"] for a in ex["actions"]]
    assert ex["suggestion"] == {"action": "dismiss", "confidence": "medium", "code": "stage_overlap",
                                "reason": ex["suggestion"]["reason"], "params": {"reason": "known_quirk"}}


def test_a_long_overlap_between_stages_is_left_to_a_person(db):
    rec(db, "REM", "20:00:00", "21:30:00")
    rec(db, "Core", "20:10:00", "21:30:00")                  # 80 min of different stages
    ex = service.annotate(db, raise_item(db))
    assert ex["suggestion"]["action"] == "ask_later" and ex["suggestion"]["confidence"] == "low"


def test_mixed_night_removes_only_the_duplicate(db):
    a = rec(db, "Core", "19:54:30", "20:35:39")
    b = rec(db, "Core", "19:55:00", "20:35:39")
    c = rec(db, "REM", "20:35:39", "21:14:48")
    d = rec(db, "Core", "21:05:16", "22:01:29")              # overlaps REM by 9 min: a hand-over, stays
    item = raise_item(db)
    ex = service.annotate(db, item)
    assert ex["cause"]["code"] == "mixed" and ex["suggestion"]["confidence"] == "medium"
    snap = MagicMock(return_value="/data/backups/pre_review_x.db")
    out = service.perform(db, item, "remove_duplicates", snapshot=snap)
    snap.assert_called_once()
    left = [r[0] for r in db.execute("SELECT id FROM health_sleep ORDER BY id")]
    assert left == [a, c, d] and b not in left               # the later-stored copy went, nothing else
    row = db.execute("SELECT status, resolution, resolved_by FROM review_queue WHERE id = ?", (item,)).fetchone()
    assert tuple(row) == ("resolved", "removed 1 duplicate sleep record", "manual")
    act = db.execute("SELECT action, after, snapshot FROM review_actions WHERE id = ?", (out["action_id"],)).fetchone()
    assert act["action"] == "remove_duplicates" and '"deleted"' in act["after"] and "pre_review_x.db" in act["snapshot"]


def test_three_copies_keep_the_first(db):
    a = rec(db, "Core", "19:00:00", "20:00:00")
    rec(db, "Core", "19:00:20", "20:00:10")
    rec(db, "Core", "19:00:40", "20:00:30")
    item = raise_item(db)
    service.perform(db, item, "remove_duplicates", snapshot=lambda: None)
    assert [r[0] for r in db.execute("SELECT id FROM health_sleep")] == [a]


def test_undo_puts_the_records_back_and_refuses_when_one_was_stored_since(db):
    rec(db, "Core", "19:54:30", "20:35:39")
    b = rec(db, "Core", "19:55:00", "20:35:39")
    item = raise_item(db)
    out = service.perform(db, item, "remove_duplicates", snapshot=lambda: None)
    assert db.execute("SELECT COUNT(*) FROM health_sleep").fetchone()[0] == 1
    service.undo(db, out["action_id"])
    restored = db.execute("SELECT id, start_ts, end_ts, stage, source FROM health_sleep WHERE id = ?", (b,)).fetchone()
    assert tuple(restored) == (b, f"{NIGHT}T19:55:00Z", f"{NIGHT}T20:35:39Z", "Core", "Watch")
    assert db.execute("SELECT status FROM review_queue WHERE id = ?", (item,)).fetchone()[0] == "open"
    # again, but a re-import stores the same record before the undo
    out = service.perform(db, item, "remove_duplicates", snapshot=lambda: None)
    rec(db, "Core", "19:55:00", "20:35:39")
    with pytest.raises(Conflict):
        service.undo(db, out["action_id"])
    assert db.execute("SELECT status FROM review_queue WHERE id = ?", (item,)).fetchone()[0] == "resolved"


def test_nothing_to_remove_is_refused_and_dismiss_still_works_when_the_overlap_is_gone(db):
    item = raise_item(db)                                      # no sleep rows at all
    ex = service.annotate(db, item)
    assert ex["cause"]["code"] == "gone" and ex["suggestion"]["action"] == "dismiss"
    with pytest.raises(ValueError):
        service.perform(db, item, "remove_duplicates", snapshot=lambda: None)
    service.perform(db, item, "dismiss", {"reason": "known_quirk"})
    assert db.execute("SELECT status FROM review_queue WHERE id = ?", (item,)).fetchone()[0] == "dismissed"


def test_only_the_offered_actions_run_and_removal_is_not_a_bulk_or_rule_action(db):
    rec(db, "REM", "20:00:00", "21:30:00")
    rec(db, "Core", "20:10:00", "21:30:00")
    item = raise_item(db)
    with pytest.raises(ValueError):                            # no duplicates, so the action is not offered
        service.perform(db, item, "remove_duplicates", snapshot=lambda: None)
    assert "remove_duplicates" not in rules.ALLOWED_ACTIONS
    assert "remove_duplicates" not in bulk.BULK_ACTIONS


def test_the_scan_explains_a_new_item_and_backfill_covers_the_kind(db):
    rec(db, "Core", "19:54:30", "20:35:39")
    rec(db, "Core", "19:55:00", "20:35:39")
    from datetime import datetime, timezone
    out = health_scan.scan_sleep_overlaps(db, now=datetime(2026, 12, 20, tzinfo=timezone.utc))
    assert out["raised"] == 1
    row = db.execute("SELECT explanation, suggested_action, group_key FROM review_queue WHERE kind = 'sleep_overlap'").fetchone()
    assert row["explanation"] and row["suggested_action"] == "remove_duplicates" and row["group_key"] == "sleep_overlap|duplicate_records"
    db.execute("UPDATE review_queue SET explanation = NULL, suggested_action = NULL")
    db.commit()
    assert service.backfill(db)["explained"] == 1
