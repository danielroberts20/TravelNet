"""The location models' feature layer: stops, hours and days (ml/features/), on invented data only."""
import sqlite3
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pytest

from database.review.sub_place_scan import still_stretches
from ml.features import stay_points
from ml.features.build import rebuild
from ml.features.common import load_fixes
import fake_trip

TABLES = ("ml_stay_points", "ml_hour_facts", "ml_day_facts")
HOME, CAFE, FAR = (10.0, -150.0), (10.01, -149.992), (12.0, -148.0)


@pytest.fixture
def db(tmp_path):
    from database.location.known_places.table import table as places
    from database.location.noise.table import table as noise
    from database.location.overland.table import table as overland
    from database.places.table import table as geo
    from database.flights.table import table as flights
    from database.ml.features import table as features
    from database.periods.table import table as periods
    from database.transition.country.table import table as countries
    from database.transition.timezone.table import table as zones
    path = tmp_path / "t.db"
    with patch("database.connection.DB_FILE", path):
        for t in (geo, overland, places, noise, periods, flights, countries, zones, features):
            t.init()
        noise.init_clean_view()
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    zone(conn, "2029-12-01T00:00:00Z", "UTC", "+00:00")
    yield conn
    conn.close()


def zone(conn, at, tz, offset):
    conn.execute("INSERT INTO transition_timezone (transitioned_at, from_tz, to_tz, from_offset, to_offset) "
                 "VALUES (?, 'UTC', ?, '+00:00', ?)", (at, tz, offset))
    conn.commit()


def ts(t: datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def at(day, hour=0, minute=0):
    return datetime(2030, 1, day, hour, minute, tzinfo=timezone.utc)


def fixes(conn, start: datetime, end: datetime, where, every=4, motion=None):
    rows, t = [], start
    while t <= end:
        rows.append((ts(t), where[0], where[1], motion))
        t += timedelta(minutes=every)
    conn.executemany("INSERT INTO location_overland (device_id, timestamp, latitude, longitude, motion) "
                     "VALUES ('invented', ?, ?, ?, ?)", rows)
    conn.commit()


def place(conn, pid, where, radius=100, merged_into=None):
    conn.execute("INSERT INTO known_places (id, label, latitude, longitude, radius_m, first_seen, merged_into, deleted_at) "
                 "VALUES (?, 'invented', ?, ?, ?, '2030-01-01T00:00:00Z', ?, ?)",
                 (pid, *where, radius, merged_into, "2030-01-02T00:00:00Z" if merged_into else None))
    conn.commit()


def visit(conn, pid, start, end, superseded=None):
    conn.execute("INSERT INTO place_visits (known_place_id, arrived_at, departed_at, superseded_by) VALUES (?, ?, ?, ?)",
                 (pid, ts(start), ts(end), superseded))
    conn.commit()


def build(conn, from_day=None, to_day=None):
    return rebuild(conn, from_day and f"2030-01-{from_day:02d}", to_day and f"2030-01-{to_day:02d}",
                   now=at(31, 12))


def table(conn, name):
    return [tuple(r) for r in conn.execute(f"SELECT * FROM {name} ORDER BY 1")]


def day(conn, n):
    return conn.execute("SELECT * FROM ml_day_facts WHERE date = ?", (f"2030-01-{n:02d}",)).fetchone()


def hours(conn, n):
    return conn.execute("SELECT * FROM ml_hour_facts WHERE local_date = ? ORDER BY hour_utc",
                        (f"2030-01-{n:02d}",)).fetchall()


# ── the invented trip ────────────────────────────────────────────────────────

def test_every_day_has_a_row_and_bases_follow_the_trip(db):
    trip = fake_trip.make_trip(45)
    fake_trip.load(db, trip)
    result = rebuild(db, to_date=trip.days[-1]["date"])
    assert result["days"] == 45
    rows = db.execute("SELECT * FROM ml_day_facts ORDER BY date").fetchall()
    assert [r["date"] for r in rows] == [d["date"] for d in trip.days]
    assert [r["base_place_id"] for r in rows] == [d["base_id"] for d in trip.days]
    assert rows[19]["nights_at_base"] == 20 and rows[20]["nights_at_base"] == 1
    assert all(r["phase"] is None for r in rows)


def test_rebuilding_twice_or_in_parts_gives_identical_rows(db):
    trip = fake_trip.make_trip(30)
    fake_trip.load(db, trip)
    rebuild(db, to_date="2030-01-30")
    full = {t: table(db, t) for t in TABLES}
    rebuild(db, to_date="2030-01-30")
    assert {t: table(db, t) for t in TABLES} == full
    rebuild(db, "2030-01-23", "2030-01-30")
    assert {t: table(db, t) for t in TABLES} == full


def test_stops_read_a_day_at_a_time_match_one_scan_of_everything(db):
    fake_trip.load(db, fake_trip.make_trip(12))
    everything = load_fixes(db, "2029-01-01T00:00:00Z", "2031-01-01T00:00:00Z")
    whole = stay_points.join(still_stretches(everything, 75, 5))
    chunked = stay_points.scan(db, everything[0]["t"], everything[-1]["t"] + 1)
    assert [(s["from"], s["to"]) for s in chunked] == [(s["from"], s["to"]) for s in whole]


def test_a_rebuilt_day_keeps_its_phase_until_the_rule_runs(db):
    fixes(db, at(1), at(3, 23, 56), HOME, every=30)
    build(db, to_day=2)
    db.execute("UPDATE ml_day_facts SET phase = 'settled' WHERE date = '2030-01-01'")
    build(db, to_day=2)
    assert [day(db, 1)["phase"], day(db, 2)["phase"]] == ["settled", None]


def test_a_backfill_also_recounts_movement_novelty():
    from scheduled_tasks import ml_location_daily as flow
    with patch.object(flow, "get_conn"), patch.object(flow, "rebuild", side_effect=lambda conn, since: {"days": 1}), \
         patch.object(flow, "recount_from", return_value=4) as recount:
        assert flow.rebuild_features.fn() == {"days": 1} and not recount.called
        assert flow.rebuild_features.fn("2030-01-01") == {"days": 1, "novelty_days": 4}


def wander(conn, start, end):
    """One stay in blocks of 40 minutes, each begun by a fix 45 m to the other side: 90 m from the block before's first."""
    t, side = start, 1
    while t < end:
        fixes(conn, t, t, (HOME[0], HOME[1] + 0.00041 * side))
        fixes(conn, t + timedelta(minutes=4), min(t + timedelta(minutes=36), end), HOME)
        t, side = t + timedelta(minutes=40), -side


def test_a_stay_cut_up_by_gps_wander_is_one_stop(db):
    place(db, 1, HOME)
    wander(db, at(1), at(1, 10))
    fixes(db, at(1, 10, 10), at(1, 12), CAFE)
    build(db, to_day=1)
    stops = db.execute("SELECT * FROM ml_stay_points ORDER BY start_ts").fetchall()
    raw = still_stretches(load_fixes(db, "2030-01-01T00:00:00Z", "2030-01-02T00:00:00Z"), 75, 5)
    assert len(raw) > 5 and len(stops) == 2
    assert stops[0]["start_ts"] == ts(at(1)) and stops[0]["known_place_id"] == 1
    assert stops[0]["n_points"] == sum(len(s["points"]) for s in raw[:-1])


def test_returning_later_or_moving_along_is_not_the_same_stop(db):
    fixes(db, at(1), at(1, 1), HOME)
    fixes(db, at(1, 1, 10), at(1, 1, 20), CAFE)
    fixes(db, at(1, 1, 30), at(1, 2), HOME)
    for k in range(6):                                        # eight minutes at every 100 m along a road
        start = at(1, 3) + timedelta(minutes=12 * k)
        fixes(db, start, start + timedelta(minutes=8), (HOME[0], HOME[1] + 0.02 + 0.00091 * k))
    build(db, to_day=1)
    assert len(table(db, "ml_stay_points")) == 9


def test_a_joined_stay_across_the_end_of_the_window_is_whole(db):
    wander(db, at(1, 20), at(2, 9))
    fixes(db, at(2, 9, 10), at(3, 12), CAFE)
    build(db, to_day=1)
    first = table(db, "ml_stay_points")[0]
    build(db, to_day=3)
    build(db, 2, 3)
    assert table(db, "ml_stay_points")[0][:3] == first[:3]
    assert db.execute("SELECT COUNT(*) FROM ml_stay_points").fetchone()[0] == 2


def test_later_data_does_not_change_earlier_days(db):
    fixes(db, at(1), at(3, 23, 56), HOME, every=30)
    build(db, to_day=2)
    before = table(db, "ml_day_facts"), table(db, "ml_hour_facts")
    fixes(db, at(4), at(9), FAR, every=30)
    build(db, to_day=2)
    assert (table(db, "ml_day_facts"), table(db, "ml_hour_facts")) == before


# ── time zones ───────────────────────────────────────────────────────────────

@pytest.mark.parametrize("local_day, length", [("2030-03-31", 23), ("2030-10-27", 25)])
def test_clock_change_days_have_23_or_25_hours(db, local_day, length):
    zone(db, "2029-12-02T00:00:00Z", "Europe/London", "+00:00")
    start = datetime.fromisoformat(local_day).replace(tzinfo=timezone.utc) - timedelta(days=1)
    fixes(db, start, start + timedelta(days=3), HOME, every=30)
    rebuild(db, to_date=local_day)
    got = db.execute("SELECT COUNT(*) FROM ml_hour_facts WHERE local_date = ?", (local_day,)).fetchone()[0]
    assert got == length


def test_a_time_zone_change_counts_every_hour_once(db):
    zone(db, "2030-01-03T12:00:00Z", "Etc/GMT-3", "+03:00")
    fixes(db, at(1), at(6), HOME, every=30)
    build(db, to_day=5)
    stamps = [r[0] for r in db.execute("SELECT hour_utc FROM ml_hour_facts ORDER BY hour_utc")]
    gaps = {datetime.fromisoformat(b.replace("Z", "+00:00")) - datetime.fromisoformat(a.replace("Z", "+00:00"))
            for a, b in zip(stamps, stamps[1:])}
    assert gaps == {timedelta(hours=1)}
    assert len(hours(db, 2)) == 21 and len(hours(db, 3)) == 24
    assert hours(db, 3)[0]["local_hour"] == 0 and hours(db, 3)[0]["tz"] == "Etc/GMT-3"


# ── gaps, visits, places, bases ──────────────────────────────────────────────

def test_a_silence_that_moved_is_unknown_and_a_still_one_is_covered(db):
    fixes(db, at(1), at(1, 8), HOME)
    fixes(db, at(1, 11), at(1, 12), HOME)          # still for three hours
    fixes(db, at(1, 15), at(1, 23, 56), FAR)       # silent for three hours and ends elsewhere
    build(db, to_day=1)
    states = {r["local_hour"]: r["state"] for r in hours(db, 1)}
    assert states[9] == states[10] == "base"
    assert states[13] == states[14] == "unknown"
    assert states[16] == "other"
    assert day(db, 1)["hours_base"] == 12 and day(db, 1)["coverage_pct"] < 90


def test_superseded_visits_are_ignored_and_merged_places_followed(db):
    place(db, 1, HOME)
    place(db, 2, CAFE)
    place(db, 3, CAFE, merged_into=2)
    fixes(db, at(1), at(1, 8, 56), HOME)
    fixes(db, at(1, 9), at(1, 11), CAFE)
    fixes(db, at(1, 11, 4), at(1, 23, 56), HOME)
    visit(db, 3, at(1, 9), at(1, 11))
    visit(db, 1, at(1, 9), at(1, 23), superseded=1)
    build(db, to_day=1)
    cafe = db.execute("SELECT known_place_id, visit_id FROM ml_stay_points WHERE start_ts = ?",
                      (ts(at(1, 9)),)).fetchone()
    assert tuple(cafe) == (2, 1)
    assert [r["known_place_id"] for r in hours(db, 1) if r["state"] == "known"] == [2, 2]
    row = day(db, 1)
    assert (row["base_place_id"], row["places_visited"], row["first_time_places"]) == (1, 2, 2)
    assert row["left_base_at"] == ts(at(1, 9)) and row["returned_at"] == ts(at(1, 11, 4))


def test_after_an_overnight_flight_the_evening_decides_the_base(db):
    fixes(db, at(1), at(1, 22), HOME)
    fixes(db, at(2, 8), at(2, 23, 56), FAR)        # nothing recorded in the air
    db.execute("INSERT INTO flights (origin_iata, destination_iata, departed_at, arrived_at, source) "
               "VALUES ('AAA', 'BBB', ?, ?, 'manual')", (ts(at(1, 23)), ts(at(2, 7))))
    db.commit()
    build(db, to_day=2)
    second = day(db, 2)
    assert second["base_carried"] == 0 and second["base_lat"] == pytest.approx(FAR[0], abs=0.001)
    assert second["nights_at_base"] == 1 and second["was_in_transit"] == 1 and second["max_km_from_base"] < 1


def test_a_day_with_no_night_and_no_evening_carries_the_base(db):
    fixes(db, at(1), at(1, 22), HOME)
    fixes(db, at(2, 8), at(2, 12), FAR)
    build(db, to_day=2)
    assert day(db, 2)["base_carried"] == 1 and day(db, 2)["base_lat"] == day(db, 1)["base_lat"]


def test_a_pin_on_the_spot_beats_the_neighbour_the_visit_recorded(db):
    place(db, 1, (10.0025, -150.0), radius=350)     # about 280 m away, where the visit was recorded
    place(db, 2, (10.0003, -150.0))                 # about 30 m away
    fixes(db, at(1), at(1, 23, 56), HOME)
    visit(db, 1, at(1), at(1, 23, 56))
    build(db, to_day=1)
    assert day(db, 1)["base_place_id"] == 2
    assert [tuple(r) for r in db.execute("SELECT known_place_id, visit_id FROM ml_stay_points")] == [(2, 1)]


def test_a_base_nearby_stays_the_same_base(db):
    fixes(db, at(1), at(1, 23, 56), HOME)
    fixes(db, at(2), at(2, 23, 56), (10.002, -150.0))        # about 220 m away
    build(db, to_day=2)
    assert day(db, 2)["base_lat"] == day(db, 1)["base_lat"] and day(db, 2)["nights_at_base"] == 2


def test_noise_is_left_out(db):
    fixes(db, at(1), at(1, 23, 56), HOME)
    fixes(db, at(1, 12, 1), at(1, 12, 1), FAR)
    bad = db.execute("SELECT id FROM location_overland WHERE latitude = ?", (FAR[0],)).fetchone()[0]
    db.execute("INSERT INTO location_noise (overland_id, tier, reason) VALUES (?, 1, 'invented')", (bad,))
    db.commit()
    build(db, to_day=1)
    assert day(db, 1)["max_km_from_base"] < 0.1


# ── the flow ─────────────────────────────────────────────────────────────────

def test_the_flow_rebuilds_then_runs_the_models():
    from scheduled_tasks import ml_location_daily as flow
    with patch.object(flow, "rebuild_features", return_value={"days": 7}) as features, \
         patch.object(flow, "mark_phases", return_value={"days": 7}), \
         patch.object(flow, "build_journeys", return_value={"days": 3}) as found, \
         patch.object(flow, "surprising_days", return_value={"cards": 0}), \
         patch.object(flow, "place_suggestions", return_value={"raised": 0}), \
         patch.object(flow, "place_type_questions", return_value={"grouping": None}), \
         patch.object(flow, "day_type_questions", return_value={"cards": 0}), \
         patch.object(flow, "day_name_questions", return_value={"cards": 0}), \
         patch.object(flow.runner, "run_daily", return_value={}) as models, \
         patch.object(flow, "record_flow_result"), patch.object(flow, "get_run_logger"):
        assert flow.ml_location_daily_flow.fn("2030-01-01") == {"features": {"days": 7}, "phases": {"days": 7},
                                                            "models": {}, "surprise": {"cards": 0},
                                                            "places": {"raised": 0},
                                                            "types": {"grouping": None},
                                                            "journeys": {"days": 3}}
    features.assert_called_once_with("2030-01-01")
    found.assert_called_once_with("2030-01-01")
    models.assert_called_once()


def test_the_flow_finishes_its_work_then_fails_when_a_model_did():
    from scheduled_tasks import ml_location_daily as flow
    outcomes = {"loc_a": flow.runner.MODEL_FAILED, "loc_b": "model"}
    with patch.object(flow, "rebuild_features"), patch.object(flow, "mark_phases"), patch.object(flow, "surprising_days"), \
         patch.object(flow, "place_suggestions"), patch.object(flow, "place_type_questions"), patch.object(flow, "day_type_questions"), patch.object(flow, "day_name_questions"), patch.object(flow, "build_journeys") as found, patch.object(flow.runner, "run_daily", return_value=outcomes), \
         patch.object(flow, "record_flow_result") as recorded, patch.object(flow, "get_run_logger"):
        with pytest.raises(RuntimeError, match="loc_a"):
            flow.ml_location_daily_flow.fn()
    assert found.called and recorded.called
