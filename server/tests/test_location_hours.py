"""Stored hours and stay shapes (database/location/hours/): what is written, and what makes a row go stale.
All positions are invented."""
import json
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pytest

import database.connection as connection
from database.location.clean.table import table as clean_table
from database.location.hours import build
from database.location.hours.table import table as hours_table
from database.location.known_places.table import table as known_places_table
from database.location.noise.table import table as noise_table
from database.location.overland.table import table as overland_table
from database.location.table import table as shortcuts_table
from database.places.table import table as geo_table

T0 = datetime(2026, 1, 10, 10, tzinfo=timezone.utc)
NOW = T0 + timedelta(hours=5, minutes=20)
M = 1 / 111_195          # one metre of latitude in degrees


def at(mins):
    return (T0 + timedelta(minutes=mins)).strftime("%Y-%m-%dT%H:%M:%SZ")


def run(sql, *args):
    with connection.get_conn() as conn:
        return conn.execute(sql, args).fetchall()


def fix(mins, metres, accuracy=8.0):
    run("INSERT INTO location_overland (device_id, timestamp, latitude, longitude, horizontal_accuracy) VALUES ('d', ?, ?, 0, ?)",
        at(mins), metres * M, accuracy)
    return run("SELECT MAX(id) FROM location_overland")[0][0]


def shortcut(mins, metres=0):
    run("INSERT INTO location_shortcuts (timestamp, latitude, longitude, device, battery) VALUES (?, ?, 0, 'p', 50)", at(mins), metres * M)


def hours():
    return {r["hour"][11:]: r for r in run("SELECT * FROM location_hours")}


def shapes():
    return {r["visit_id"]: r for r in run("SELECT * FROM location_stay_shapes")}


@pytest.fixture
def db(tmp_path):
    with patch.object(connection, "DB_FILE", tmp_path / "t.db"):
        for t in (geo_table, shortcuts_table, overland_table, known_places_table, noise_table, clean_table, hours_table):
            t.init()
        known_places_table.init_cleaned_view()
        yield


@pytest.fixture
def day(db):
    """Three hours of fixes (10, 11 and 13 o'clock) and a visit from 10:00 to 11:30."""
    for m in range(0, 120, 10):
        fix(m, 1.2 * m)                           # 12 m every 10 minutes: just enough to count
    fix(185, 5000)
    run("INSERT INTO known_places (id, latitude, longitude, radius_m, first_seen) VALUES (1, 0, 0, 200, ?)", at(0))
    run("INSERT INTO place_visits (id, known_place_id, arrived_at, departed_at) VALUES (7, 1, ?, ?)", at(0), at(90))
    build.fill(NOW)


def test_finished_hours_are_stored_and_the_current_one_is_not(day):
    h = hours()
    assert sorted(h) == ["10", "11", "12", "13", "14"]            # 12 and 14 are silent; 15 is still running
    assert h["10"]["points"] == 6 and h["10"]["path_m"] == pytest.approx(60, abs=0.1)
    assert (h["10"]["first_ts"], h["10"]["last_ts"]) == (at(0), at(50))
    assert h["12"]["points"] == 0 and h["12"]["first_ts"] is None and h["12"]["track"] == "[]"
    assert json.loads(h["13"]["track"]) == [[300, 5000 * M, 0]]
    assert build.fill(NOW) == {"hours": 0, "stays": 0}


def test_distance_leaves_out_wobble_jumps_and_imprecise_fixes(db):
    fix(0, 0); fix(1, 5); fix(2, 105); fix(3, 900, accuracy=500); fix(4, 9_000_000); fix(5, 9_000_100)
    build.fill(NOW)
    assert hours()["10"]["path_m"] == pytest.approx(200, abs=0.5)
    assert hours()["10"]["points"] == 6                           # the map still draws them all


@pytest.mark.parametrize("change, gone", [
    (lambda: fix(25, 30), ["10"]),
    (lambda: fix(58, 70), ["10", "11"]),                          # within 3 minutes of the next hour
    (lambda: shortcut(130), ["12"]),
    (lambda: run("DELETE FROM location_overland WHERE timestamp = ?", at(185)), ["13"]),
    (lambda: run("UPDATE location_overland SET latitude = 1 WHERE timestamp = ?", at(185)), ["13"]),
    (lambda: run("UPDATE location_overland SET battery_level = 1"), []),
    (lambda: run("INSERT INTO location_noise (overland_id, tier, reason) SELECT id, 1, 'x' FROM location_overland WHERE timestamp = ?",
                 at(20)), ["10"]),
])
def test_a_change_removes_only_the_hours_it_touches(day, change, gone):
    before = set(hours())
    change()
    assert sorted(before - set(hours())) == gone
    build.fill(NOW)
    assert set(hours()) == before


def test_unflagging_a_fix_brings_it_back(day):
    run("INSERT INTO location_noise (overland_id, tier, reason) SELECT id, 3, 'x' FROM location_overland WHERE timestamp = ?", at(20))
    build.fill(NOW)
    assert hours()["10"]["points"] == 5 and shapes()[7]["point_count"] == 9
    run("DELETE FROM location_noise")
    assert "10" not in hours() and not shapes()
    build.fill(NOW)
    assert hours()["10"]["points"] == 6 and shapes()[7]["point_count"] == 10


def test_the_line_uses_cleaned_positions_and_leaves_spikes_out(day):
    run("INSERT INTO location_track_clean (overland_id, latitude, longitude, moving, spike) "
        "SELECT id, 1, 2, 0, timestamp = ? FROM location_overland WHERE timestamp < ?", at(50), at(60))
    with connection.get_conn() as conn:
        build.forget_hours(conn, at(0), at(59))
    build.fill(NOW)
    line = json.loads(hours()["10"]["track"])
    assert {tuple(p[1:]) for p in line} == {(1, 2)} and line[-1][0] == 2400      # the 10:50 spike is gone
    assert hours()["10"]["path_m"] == pytest.approx(60, abs=0.1)                 # distances stay on the recorded track


def test_a_stay_follows_its_visit_and_its_place(day):
    s = shapes()[7]
    assert s["point_count"] == 10 and s["latitude"] == pytest.approx(54 * M) and 25 <= s["radius_m"] <= 200
    run("UPDATE place_visits SET departed_at = ?", at(50))
    build.fill(NOW)
    assert shapes()[7]["point_count"] == 6
    run("UPDATE known_places SET latitude = ?, radius_m = 30", 20 * M)
    build.fill(NOW)
    assert shapes()[7]["radius_m"] <= 30
    run("UPDATE place_visits SET superseded_by = 7")
    build.fill(NOW)
    assert not shapes()


def test_where_visits_overlap_a_point_belongs_to_the_earlier_one(day):
    run("INSERT INTO place_visits (id, known_place_id, arrived_at, departed_at) VALUES (8, 1, ?, ?)", at(60), at(110))
    build.fill(NOW)
    assert shapes()[7]["point_count"] == 10 and shapes()[8]["point_count"] == 2   # 11:40 and 11:50


def test_history_fills_in_a_few_hours_at_a_time_newest_first(day):
    run("DELETE FROM location_hours")
    with patch.object(build, "HOURS_PER_RUN", 2):
        assert build.fill(NOW)["hours"] == 2
        assert sorted(hours()) == ["13", "14"]


def test_the_address_backlog_count_uses_its_index(db):
    plan = run("EXPLAIN QUERY PLAN SELECT COUNT(*) FROM places "
               "WHERE (geocoded_at IS NULL OR raw_json IS NULL) AND lat_snap IS NOT NULL")
    assert "idx_places_to_geocode" in plan[0]["detail"]
