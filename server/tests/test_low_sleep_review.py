"""Short-night review cards: which nights are raised, what the answers do, and Undo. All data here is invented."""

import sys
import types
from datetime import datetime, timezone
from unittest.mock import patch

import pytest

try:
    import prompt  # noqa: F401
except ImportError:  # server/app/prompt.py is private and absent in CI
    _stub = types.ModuleType("prompt")
    _stub.TRANSACTION_PROMPT = "CATEGORIES:\n{category_block}\nPAIRS:\n{valid_pairs_block}\n"
    sys.modules["prompt"] = _stub

import sqlite3

from database.health.sleep import labels
from database.ml.model_store import table as model_store
from database.review import low_sleep, service
from database.review.actions import ReviewActionsTable
from database.review.queue import ReviewQueueTable

NOW = datetime(2031, 3, 20, 12, 0, tzinfo=timezone.utc)


@pytest.fixture
def env():
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.executescript(
        """
        CREATE TABLE health_heart_rate (id INTEGER PRIMARY KEY, timestamp TEXT, source TEXT);
        CREATE TABLE health_quantity (id INTEGER PRIMARY KEY, timestamp TEXT, source TEXT);
        CREATE TABLE health_sleep (id INTEGER PRIMARY KEY, start_ts TEXT, end_ts TEXT, stage TEXT, duration_hr REAL, source TEXT);
        CREATE TABLE transition_timezone (transitioned_at TEXT, to_tz TEXT, to_offset TEXT);
        CREATE TABLE daily_summary (date TEXT PRIMARY KEY, timezone TEXT, utc_start TEXT, utc_end TEXT, steps INTEGER,
            wake_time_local TEXT, sleep_time_local TEXT, sleep_hours REAL, awake_hours REAL, deep_sleep_hours REAL,
            rem_sleep_hours REAL, light_sleep_hours REAL, sleep_efficiency_pct REAL, restorative_sleep_pct REAL,
            sleep_midpoint_hr REAL);
        INSERT INTO transition_timezone VALUES ('2031-01-01T00:00:00Z', 'UTC', '+00:00');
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


def night(db, date, start="01:00", end="03:00"):
    hours = (datetime.fromisoformat(f"{date}T{end}") - datetime.fromisoformat(f"{date}T{start}")).total_seconds() / 3600
    db.execute("INSERT INTO health_sleep (start_ts, end_ts, stage, duration_hr, source) VALUES (?,?,'Core',?,'Watch')",
               (f"{date}T{start}:00Z", f"{date}T{end}:00Z", hours))


def reading(db, ts, source="Test Watch"):
    db.execute("INSERT INTO health_heart_rate (timestamp, source) VALUES (?,?)", (ts, source))


def items(db):
    return {r["ref_key"]: r for r in db.execute("SELECT * FROM review_queue WHERE kind = 'low_sleep'")}


def test_scan_raises_short_and_cut_off_nights_once(env):
    night(env, "2031-03-10")                             # short, watch kept recording
    reading(env, "2031-03-10T03:10:00Z")
    night(env, "2031-03-11", "00:00", "07:00")           # long, watch kept recording
    reading(env, "2031-03-11T07:05:00Z")
    night(env, "2031-03-12", "00:00", "06:00")           # long, then silent: only the phone for two hours
    reading(env, "2031-03-12T07:30:00Z", source="Test iPhone")
    reading(env, "2031-03-12T09:00:00Z")
    night(env, "2031-03-13", "00:00", "02:00")           # split sleep that adds up to enough
    night(env, "2031-03-13", "08:00", "12:00")
    reading(env, "2031-03-13T12:05:00Z")
    night(env, "2031-03-20", "02:00", "03:00")           # ended under 12 hours ago: left for later
    assert low_sleep.scan(env, now=NOW) == {"raised": 2}
    assert set(items(env)) == {"2031-03-10", "2031-03-12"}
    assert items(env)["2031-03-12"]["suggested_action"] == "watch_died"
    assert items(env)["2031-03-10"]["suggested_action"] is None
    assert low_sleep.scan(env, now=NOW) == {"raised": 0}


def test_no_data_at_all_after_sleep_is_not_called_silence(env):
    night(env, "2031-03-10", "00:00", "06:00")           # nothing has synced since
    assert low_sleep.scan(env, now=NOW) == {"raised": 0}


@pytest.mark.parametrize("answer,blank", [("watch_died", True), ("watch_off", True), ("real_short", False)])
def test_answer_and_undo(env, answer, blank):
    night(env, "2031-03-10")
    env.execute("INSERT INTO daily_summary (date, timezone, utc_start, utc_end, steps, sleep_hours, sleep_midpoint_hr) "
                "VALUES ('2031-03-10', 'UTC', '2031-03-10T00:00:00Z', '2031-03-11T00:00:00Z', 1234, 2.0, 2.0)")
    low_sleep.scan(env, now=NOW)
    item = items(env)["2031-03-10"]
    done = service.perform(env, item["id"], answer)
    row = env.execute("SELECT * FROM daily_summary").fetchone()
    assert row["steps"] == 1234 and row["sleep_time_local"] is not None
    assert (row["sleep_hours"] is None) is blank and (row["sleep_midpoint_hr"] is None) is blank
    assert [tuple(r)[:2] for r in env.execute("SELECT * FROM sleep_night_labels")] == [("2031-03-10", answer)]
    assert labels.is_incomplete(env, "2031-03-10") is blank
    assert env.execute("SELECT COUNT(*) FROM health_sleep").fetchone()[0] == 1          # raw records never change

    service.undo(env, done["action_id"])
    row = env.execute("SELECT * FROM daily_summary").fetchone()
    assert row["sleep_hours"] == 2.0 and row["sleep_midpoint_hr"] is not None
    assert env.execute("SELECT COUNT(*) FROM sleep_night_labels").fetchone()[0] == 0
    assert items(env)["2031-03-10"]["status"] == "open"
