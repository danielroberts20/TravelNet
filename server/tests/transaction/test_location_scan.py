"""
test_location_scan.py: the Location finders that feed the shared review queue.

Covers:
  unnamed places: raised once, ignored when named/deleted/never visited, closed automatically once named
  GPS jumps: a fast long hop is raised, normal travel and short wobble are not, flights and noise-flagged points are
             skipped, a dismissed item is never raised again
  route: POST /upload/review-queue/scan/location runs both; other domains are refused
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
from database.review import location_scan
from database.review.queue import ReviewQueueTable

NOW = datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc)


@pytest.fixture
def env(db):
    db.executescript(
        """
        CREATE TABLE places (id INTEGER PRIMARY KEY, locality TEXT, city TEXT, suburb TEXT, country TEXT);
        CREATE TABLE known_places (
            id INTEGER PRIMARY KEY, label TEXT, latitude REAL, longitude REAL, place_id INTEGER,
            visit_count INTEGER DEFAULT 0, total_time_mins INTEGER DEFAULT 0, last_visited TEXT,
            deleted_at TEXT, merged_into INTEGER);
        CREATE TABLE location_overland (id INTEGER PRIMARY KEY, timestamp TEXT, latitude REAL, longitude REAL);
        CREATE TABLE location_noise (id INTEGER PRIMARY KEY, overland_id INTEGER);
        CREATE TABLE flights (id INTEGER PRIMARY KEY, departed_at TEXT, arrived_at TEXT);
        INSERT INTO places VALUES (1, 'St Kilda', NULL, NULL, 'Australia');
        """
    )
    db.commit()
    queue = ReviewQueueTable()
    with patch("database.review.queue.get_conn", side_effect=lambda read_only=False: db), \
         patch("database.review.location_scan.get_conn", side_effect=lambda read_only=False: db), \
         patch.object(location_scan, "queue", queue):
        queue.init()
        yield types.SimpleNamespace(db=db, queue=queue)


def place(db, pid, label, *, visits=1, deleted=None, merged=None):
    db.execute(
        "INSERT INTO known_places (id, label, latitude, longitude, place_id, visit_count, total_time_mins, last_visited, "
        "deleted_at, merged_into) VALUES (?,?,?,?,?,?,?,?,?,?)",
        (pid, label, -37.86, 144.98, 1, visits, 90, "2026-12-17T10:00:00Z", deleted, merged))
    db.commit()


def fix(db, fid, ts, lat, lon):
    db.execute("INSERT INTO location_overland (id, timestamp, latitude, longitude) VALUES (?,?,?,?)", (fid, ts, lat, lon))
    db.commit()


# ───────────────────────────── unnamed places ─────────────────────────────

def test_unnamed_visited_place_is_raised_once(env):
    place(env.db, 1, None)
    place(env.db, 2, "   ")
    assert location_scan.scan_unnamed_places(env.db)["raised"] == 2
    assert location_scan.scan_unnamed_places(env.db)["raised"] == 0           # same items next time
    items = env.queue.list("location", "unnamed_place")
    assert {i["ref_key"] for i in items} == {"1", "2"}
    assert "near St Kilda" in items[0]["title"]
    assert items[0]["payload"]["visits"] == 1


def test_named_deleted_merged_or_never_visited_places_are_ignored(env):
    place(env.db, 1, "Home")
    place(env.db, 2, None, deleted="2026-12-01T00:00:00Z")
    place(env.db, 3, None, merged=1)
    place(env.db, 4, None, visits=0)
    assert location_scan.scan_unnamed_places(env.db) == {"raised": 0, "closed": 0}


def test_item_closes_itself_once_the_place_is_named(env):
    place(env.db, 1, None)
    location_scan.scan_unnamed_places(env.db)
    env.db.execute("UPDATE known_places SET label = 'Nomads' WHERE id = 1")
    env.db.commit()
    assert location_scan.scan_unnamed_places(env.db)["closed"] == 1
    assert env.queue.list("location", "unnamed_place") == []                  # none left open
    assert env.queue.list("location", "unnamed_place", status="resolved")[0]["ref_key"] == "1"


def test_dismissed_unnamed_place_is_not_raised_again(env):
    place(env.db, 1, None)
    location_scan.scan_unnamed_places(env.db)
    item = env.queue.list("location", "unnamed_place")[0]
    env.queue.close(item["id"], "dismissed", "not a place")
    assert location_scan.scan_unnamed_places(env.db)["raised"] == 0
    assert env.queue.list("location", "unnamed_place") == []


# ───────────────────────────── GPS jumps ─────────────────────────────

def test_fast_long_hop_is_raised_with_its_numbers(env):
    fix(env.db, 1, "2026-12-17T10:00:00Z", -37.8, 144.9)
    fix(env.db, 2, "2026-12-17T10:05:00Z", -33.9, 151.2)       # Melbourne to Sydney in five minutes
    assert location_scan.scan_jumps(env.db, NOW)["raised"] == 1
    item = env.queue.list("location", "suspicious_jump")[0]
    assert item["ref_key"] == "2"
    assert item["payload"]["distance_km"] > 700 and item["payload"]["speed_kmh"] > 5000
    assert "GPS jumped" in item["title"]


def test_normal_travel_and_short_wobble_are_not_raised(env):
    fix(env.db, 1, "2026-12-17T10:00:00Z", -37.8, 144.9)
    fix(env.db, 2, "2026-12-17T11:00:00Z", -37.8, 145.5)       # about 53 km in an hour: a car
    fix(env.db, 3, "2026-12-17T11:00:10Z", -37.77, 145.5)      # 3 km in 10 s: fast but under the distance floor
    assert location_scan.scan_jumps(env.db, NOW)["raised"] == 0


def test_flight_noise_and_old_fixes_are_skipped(env):
    fix(env.db, 1, "2026-12-17T10:00:00Z", -37.8, 144.9)
    fix(env.db, 2, "2026-12-17T10:30:00Z", -33.9, 151.2)       # fast hop, but a flight covers it
    env.db.execute("INSERT INTO flights (departed_at, arrived_at) VALUES ('2026-12-17T10:05:00Z', '2026-12-17T10:25:00Z')")
    fix(env.db, 3, "2026-12-17T20:00:00Z", 51.5, -0.1)         # London a few hours later: after the flight, so a jump...
    env.db.execute("INSERT INTO location_noise (overland_id) VALUES (3)")  # ...but already flagged as noise
    fix(env.db, 4, "2026-11-01T00:00:00Z", 0.0, 0.0)           # outside the look-back window
    fix(env.db, 5, "2026-11-01T00:01:00Z", 40.0, 40.0)
    env.db.commit()
    assert location_scan.scan_jumps(env.db, NOW)["raised"] == 0


def test_dismissed_jump_is_not_raised_again_and_scan_is_idempotent(env):
    fix(env.db, 1, "2026-12-17T10:00:00Z", -37.8, 144.9)
    fix(env.db, 2, "2026-12-17T10:05:00Z", -33.9, 151.2)
    location_scan.scan_jumps(env.db, NOW)
    env.queue.close(env.queue.list("location", "suspicious_jump")[0]["id"], "dismissed", "known glitch")
    assert location_scan.scan_jumps(env.db, NOW)["raised"] == 0
    assert env.queue.counts()["location"]["total"] == 0


def test_missing_tables_do_not_break_the_scan(db):
    queue = ReviewQueueTable()
    with patch("database.review.queue.get_conn", side_effect=lambda read_only=False: db):
        queue.init()
        assert location_scan.scan_unnamed_places(db) == {"raised": 0, "closed": 0}
        assert location_scan.scan_jumps(db, NOW) == {"raised": 0}


# ───────────────────────────── route ─────────────────────────────

def test_scan_route_runs_the_location_finders_and_refuses_other_domains(env):
    place(env.db, 1, None)
    app.dependency_overrides[require_upload_token] = lambda: None
    try:
        client = TestClient(app)
        with patch("database.review.sub_place_scan.scan") as suggestions:
            r = client.post("/upload/review-queue/scan/location")
        assert r.status_code == 200
        suggestions.assert_called_once()
        assert r.json()["unnamed_places"]["raised"] == 1
        assert client.post("/upload/review-queue/scan/finance").status_code == 400
    finally:
        app.dependency_overrides.pop(require_upload_token, None)
