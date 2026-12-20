import sqlite3
from datetime import datetime, timezone
from unittest import mock

from scheduled_tasks import daily_brief as db

STATUS = {"state": "amber", "sources": [{"label": "Shortcuts location", "state": "amber"}, {"label": "FX", "state": "ok"}]}


def make(tmp_path):
    c = sqlite3.connect(tmp_path / "t.db")
    c.row_factory = sqlite3.Row
    c.executescript("""
        CREATE TABLE daily_summary (date TEXT, steps INTEGER, sleep_hours REAL, distance_km REAL, spend_gbp REAL,
                                    resting_hr REAL, city TEXT, country TEXT, is_anomaly INTEGER);
        CREATE TABLE health_gap_events (status TEXT);
        CREATE TABLE review_queue (status TEXT);
        INSERT INTO health_gap_events VALUES ('open'), ('resolved');
        INSERT INTO review_queue VALUES ('open'), ('open'), ('dismissed');
    """)
    for i in range(1, 15):
        c.execute("INSERT INTO daily_summary VALUES (?,?,?,?,?,?,?,?,?)", (f"2026-12-{i:02d}", 8000 + i, 7.0, 5.0, 10.0, 60, "X", "Y", 0))
    c.execute("INSERT INTO daily_summary VALUES ('2026-12-15', 12000, 6.5, 9.5, 42.0, NULL, 'Melbourne', 'Australia', 1)")
    return c


def test_facts_compare_the_day_to_the_previous_fortnight(tmp_path):
    f = db.build_facts(make(tmp_path), "2026-12-15", STATUS)
    assert f["day_available"] and f["day"]["steps"] == 12000 and f["day"]["is_anomaly"] is True
    assert "resting_hr" not in f["day"] and "resting_hr" not in f["vs_14d_avg"]
    assert f["vs_14d_avg"]["spend_gbp"] == 10.0 and f["vs_14d_avg"]["steps"] == 8007.5
    assert f["system"] == {"state": "amber", "late_sources": ["Shortcuts location"]}
    assert f["needs_you"] == {"open_health_gaps": 1, "open_review_items": 2}


def test_a_missing_day_is_stated_not_invented(tmp_path):
    f = db.build_facts(make(tmp_path), "2026-12-20", STATUS)
    assert f["day_available"] is False and f["day"] == {} and f["vs_14d_avg"] == {}


def test_flow_does_nothing_when_the_brief_is_off():
    with mock.patch.object(db, "feature_on", return_value=False), mock.patch.object(db, "post_brief") as post:
        assert db.run_daily_brief()["status"] == "skipped"
    post.assert_not_called()


def test_flow_sends_yesterdays_facts_when_on(tmp_path):
    conn = make(tmp_path)
    sent = {}

    def fake_post(day, facts, post=None):
        sent.update(day=day, facts=facts)
        return {"status": "ok"}

    class Ctx:
        def __enter__(self): return conn
        def __exit__(self, *a): return False

    with mock.patch.object(db, "feature_on", return_value=True), \
         mock.patch.object(db, "get_conn", return_value=Ctx()), mock.patch.object(db, "build_status", return_value=STATUS), \
         mock.patch.object(db, "post_brief", fake_post):
        out = db.run_daily_brief(now=datetime(2026, 12, 16, 7, 15, tzinfo=timezone.utc))
    assert out == {"status": "ok", "reason": None, "date": "2026-12-15"} and sent["day"] == "2026-12-15"
    assert sent["facts"]["day"]["steps"] == 12000


def test_registered_and_scheduled():
    from pathlib import Path
    from config.schedules import SCHEDULE_CONFIGS
    src = (Path(__file__).parent.parent / "app" / "deployments.py").read_text()
    assert "from scheduled_tasks.daily_brief import daily_brief_flow" in src
    assert '"daily-brief":' in src and "daily_brief_flow," in src
    assert SCHEDULE_CONFIGS["daily-brief"][0] == "20 8 * * *"


def test_yesterday_is_the_owners_local_yesterday():
    """Regression: the flow fires at 08:20 Melbourne time, which is 21:20 UTC the day before. UTC minus a day briefed the same
    day twice (the cached copy) so the card went stale."""
    import sqlite3
    c = sqlite3.connect(":memory:")
    c.execute("CREATE TABLE transition_timezone (to_tz TEXT, transitioned_at TEXT)")
    c.execute("INSERT INTO transition_timezone VALUES ('Australia/Melbourne', '2026-12-01')")
    fire = datetime(2026, 12, 19, 21, 20, tzinfo=timezone.utc)          # 08:20 on 20 Dec in Melbourne
    assert db.local_yesterday(c, fire) == "2026-12-19"
    assert db.local_yesterday(sqlite3.connect(":memory:"), fire) == "2026-12-18"   # no timezone data: falls back to UTC
