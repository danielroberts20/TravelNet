"""
test_health_scan.py: the Health finders that feed the shared review queue.

Covers:
  heart rate: implausible samples are raised once with a readable title; normal samples and old ones are not;
              a dismissed item is never raised again
  sleep: one item per night when asleep-stage records overlap by 30 minutes or more; awake periods, small touches
         and old nights are ignored
  route: POST /upload/review-queue/scan/health runs both; other domains are refused
"""

import sys
import types
from datetime import datetime, timezone
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

try:
    import prompt  # noqa: F401
except ImportError:  # server/app/prompt.py is private and absent in CI
    _stub = types.ModuleType("prompt")
    _stub.TRANSACTION_PROMPT = "CATEGORIES:\n{category_block}\nPAIRS:\n{valid_pairs_block}\n"
    sys.modules["prompt"] = _stub

from auth import require_upload_token
from conftest import app
from database.review import health_scan
from database.review.queue import ReviewQueueTable

NOW = datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc)


@pytest.fixture
def env(db):
    db.executescript(
        """
        CREATE TABLE health_heart_rate (id INTEGER PRIMARY KEY, timestamp TEXT, min_bpm REAL, avg_bpm REAL, max_bpm REAL, source TEXT);
        CREATE TABLE health_sleep (id INTEGER PRIMARY KEY, start_ts TEXT, end_ts TEXT, stage TEXT, source TEXT);
        """
    )
    db.commit()
    queue = ReviewQueueTable()
    with patch("database.review.queue.get_conn", side_effect=lambda read_only=False: db), \
         patch("database.review.health_scan.get_conn", side_effect=lambda read_only=False: db), \
         patch.object(health_scan, "queue", queue):
        queue.init()
        yield types.SimpleNamespace(db=db, queue=queue)


def hr(db, ts, lo, avg, hi, source="Watch"):
    db.execute("INSERT INTO health_heart_rate (timestamp, min_bpm, avg_bpm, max_bpm, source) VALUES (?,?,?,?,?)", (ts, lo, avg, hi, source))
    db.commit()


def sleep(db, start, end, stage="Core", source="Watch"):
    db.execute("INSERT INTO health_sleep (start_ts, end_ts, stage, source) VALUES (?,?,?,?)", (start, end, stage, source))
    db.commit()


# ───────────────────────────── heart rate ─────────────────────────────

def test_implausible_heart_rates_are_raised_once(env):
    hr(env.db, "2026-12-17T10:00:00Z", 60, 70, 250)      # too high
    hr(env.db, "2026-12-17T11:00:00Z", 12, 60, 90)       # too low
    hr(env.db, "2026-12-17T12:00:00Z", 60, 70, 120)      # normal
    assert health_scan.scan_hr_spikes(env.db, NOW)["raised"] == 2
    assert health_scan.scan_hr_spikes(env.db, NOW)["raised"] == 0
    titles = sorted(i["title"] for i in env.queue.list("health", "hr_spike"))
    assert titles == ["Implausible heart rate: 12 bpm low", "Implausible heart rate: 250 bpm high"]
    assert env.queue.list("health", "hr_spike")[0]["payload"]["source"] == "Watch"


def test_old_heart_rates_are_ignored_and_dismissed_ones_stay_dismissed(env):
    hr(env.db, "2026-11-01T10:00:00Z", 60, 70, 250)      # outside the look-back window
    hr(env.db, "2026-12-17T10:00:00Z", 60, 70, 250)
    health_scan.scan_hr_spikes(env.db, NOW)
    item = env.queue.list("health", "hr_spike")[0]
    env.queue.close(item["id"], "dismissed", "sensor glitch")
    assert health_scan.scan_hr_spikes(env.db, NOW)["raised"] == 0
    assert env.queue.counts()["health"]["total"] == 0


# ───────────────────────────── sleep ─────────────────────────────

def test_overlapping_sleep_raises_one_item_per_night(env):
    sleep(env.db, "2026-12-16T20:00:00Z", "2026-12-16T22:00:00Z", "Core", "Watch")
    sleep(env.db, "2026-12-16T21:00:00Z", "2026-12-16T23:00:00Z", "Core", "Phone")      # 1 h overlap with the first
    sleep(env.db, "2026-12-16T22:30:00Z", "2026-12-16T23:30:00Z", "Deep", "Watch")      # 30 min with the second
    sleep(env.db, "2026-12-16T23:00:00Z", "2026-12-16T23:45:00Z", "REM", "Phone")       # 30 min with the third
    assert health_scan.scan_sleep_overlaps(env.db, NOW)["raised"] == 1
    item = env.queue.list("health", "sleep_overlap")[0]
    assert item["ref_key"] == "2026-12-16" and item["payload"]["overlaps"] == 3
    assert item["payload"]["minutes"] == 120 and item["payload"]["sources"] == ["Phone", "Watch"]
    assert "120 min" in item["title"]
    assert health_scan.scan_sleep_overlaps(env.db, NOW)["raised"] == 0


def test_awake_small_and_old_overlaps_are_ignored(env):
    sleep(env.db, "2026-12-16T22:00:00Z", "2026-12-17T01:00:00Z", "Core")
    sleep(env.db, "2026-12-16T23:00:00Z", "2026-12-17T02:00:00Z", "Awake")              # awake does not count
    sleep(env.db, "2026-12-14T22:00:00Z", "2026-12-15T00:00:00Z", "Core")
    sleep(env.db, "2026-12-14T23:50:00Z", "2026-12-15T02:00:00Z", "Deep")               # 10 min touch
    sleep(env.db, "2026-11-01T22:00:00Z", "2026-11-02T02:00:00Z", "Core")
    sleep(env.db, "2026-11-01T23:00:00Z", "2026-11-02T03:00:00Z", "Core")               # old night
    assert health_scan.scan_sleep_overlaps(env.db, NOW)["raised"] == 0


def test_missing_tables_do_not_break_the_scan(db):
    queue = ReviewQueueTable()
    with patch("database.review.queue.get_conn", side_effect=lambda read_only=False: db):
        queue.init()
        assert health_scan.scan_hr_spikes(db, NOW) == {"raised": 0}
        assert health_scan.scan_sleep_overlaps(db, NOW) == {"raised": 0}


# ───────────────────────────── route ─────────────────────────────

def test_scan_route_runs_the_health_finders_and_refuses_unknown_domains(env):
    hr(env.db, "2026-12-17T10:00:00Z", 60, 70, 250)
    app.dependency_overrides[require_upload_token] = lambda: None
    try:
        client = TestClient(app)
        with patch("database.review.health_scan.datetime") as dt:
            dt.now.return_value = NOW
            dt.side_effect = lambda *a, **k: datetime(*a, **k)
            r = client.post("/upload/review-queue/scan/health")
        assert r.status_code == 200
        assert r.json()["hr_spikes"]["raised"] == 1
        assert client.post("/upload/review-queue/scan/finance").status_code == 400
    finally:
        app.dependency_overrides.pop(require_upload_token, None)
