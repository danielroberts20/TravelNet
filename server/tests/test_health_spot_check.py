import sys
import types
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pytest

try:
    import prompt  # noqa: F401
except ImportError:  # server/app/prompt.py is private and absent in CI
    _stub = types.ModuleType("prompt")
    _stub.TRANSACTION_PROMPT = "CATEGORIES:\n{category_block}\nPAIRS:\n{valid_pairs_block}\n"
    sys.modules["prompt"] = _stub

import sqlite3

import random
from database.ml.model_store import table as model_store
from database.review import health_spot_check as spot, service
from database.review.actions import ReviewActionsTable
from database.review.queue import ReviewQueueTable

NOW = datetime(2031, 3, 20, 12, 0, tzinfo=timezone.utc)


@pytest.fixture
def env():
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.executescript(
        """
        CREATE TABLE health_quantity (id INTEGER PRIMARY KEY, timestamp TEXT, metric TEXT, value REAL, source TEXT);
        CREATE TABLE health_sleep (id INTEGER PRIMARY KEY, start_ts TEXT, end_ts TEXT, stage TEXT, duration_hr REAL, source TEXT);
        CREATE TABLE transition_timezone (transitioned_at TEXT, to_tz TEXT, to_offset TEXT);
        CREATE TABLE daily_summary (date TEXT PRIMARY KEY, timezone TEXT, utc_start TEXT, utc_end TEXT);
        INSERT INTO transition_timezone VALUES (\x272031-01-01T00:00:00Z\x27, \x27UTC\x27, \x27+00:00\x27);
        """
    )
    queue, actions = ReviewQueueTable(), ReviewActionsTable()
    patches = [patch("database.review.queue.get_conn", side_effect=lambda read_only=False: db),
               patch("database.review.actions.get_conn", side_effect=lambda read_only=False: db),
               patch("database.ml.model_store.get_conn", side_effect=lambda read_only=False: db)]
    for p in patches:
        p.start()
    queue.init()
    actions.init()
    model_store.init()
    yield db
    for p in patches:
        p.stop()


def steps(db, day, *values):
    db.executemany("INSERT INTO health_quantity (timestamp, metric, value) VALUES (?, \x27Step Count\x27, ?)",
                   [(f"{day}T{10 + i:02d}:00:00Z", v) for i, v in enumerate(values)])


def cards(db):
    return db.execute("SELECT * FROM review_queue WHERE kind = ? ORDER BY id", (spot.KIND,)).fetchall()


def labels_of(db):
    return [r["value"] for r in db.execute("SELECT value FROM ml_labels WHERE superseded_by IS NULL")]


def test_raises_one_old_enough_day_and_waits(env):
    steps(env, "2031-03-19", 50)          # too recent
    assert spot.scan(env, NOW) == {"raised": 0}
    steps(env, "2031-03-10", 4000, 5000)
    steps(env, "2031-03-11", 100)
    assert spot.scan(env, NOW, random.Random(1)) == {"raised": 1}
    assert spot.scan(env, NOW + timedelta(days=40)) == {"raised": 0}       # one is still waiting
    item = cards(env)[0]
    assert item["ref_key"].split("|")[0] in ("2031-03-10", "2031-03-11")


def test_next_card_waits_ten_to_twenty_days(env):
    steps(env, "2031-03-10", 100)
    steps(env, "2031-03-11", 200)
    spot.scan(env, NOW)
    service.perform(env, cards(env)[0]["id"], "cant_check")
    created = datetime.fromisoformat(cards(env)[0]["created_at"].replace("Z", "+00:00"))
    env.execute("UPDATE review_queue SET created_at = ?", (NOW.strftime("%Y-%m-%dT%H:%M:%SZ"),))
    assert created and spot.scan(env, NOW + timedelta(days=9)) == {"raised": 0}
    assert spot.scan(env, NOW + timedelta(days=21)) == {"raised": 1}


@pytest.mark.parametrize("action, params, label", [
    ("matches", {}, "match"), ("different", {"value": "9,050"}, "match"), ("different", {"value": "7000"}, "mismatch")])
def test_answers_are_recorded_and_undone(env, action, params, label):
    steps(env, "2031-03-10", 4000, 5000)
    spot.scan(env, NOW)
    item = cards(env)[0]
    out = service.perform(env, item["id"], action, params)
    assert out["item"]["status"] == "resolved" and labels_of(env) == [label]
    service.undo(env, out["action_id"])
    assert labels_of(env) == []


def test_bad_number_changes_nothing(env):
    steps(env, "2031-03-10", 100)
    spot.scan(env, NOW)
    with pytest.raises(ValueError):
        service.perform(env, cards(env)[0]["id"], "different", {"value": "lots"})
    assert labels_of(env) == []


def test_units_and_sleep():
    assert spot.parse("sleep", "7h 32m") == spot.parse("sleep", "7:32") == 452
    assert spot.show("sleep", 452) == "7h 32m"
    assert spot.agrees("distance", 10.0, 6.21)          # miles
    assert spot.agrees("active_energy", 500, 2092)      # kJ
    assert not spot.agrees("flights", 11, 12)
