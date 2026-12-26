"""Movement novelty (ml/location/novelty/), on invented data only."""
import math
import sqlite3
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pandas as pd
import pytest

from ml.core import runner
from ml.location.novelty import data, model
from ml.location.novelty.spec import SPEC
import fake_trip

HERE = (10.0, -150.0)
AWAY = (10.05, -150.05)


@pytest.fixture
def db(tmp_path):
    from database.flights.table import table as flights
    from database.location.known_places.table import table as places
    from database.location.noise.table import table as noise
    from database.location.overland.table import table as overland
    from database.ml.cells import table as cells
    from database.ml.correlations import table as runs
    from database.ml.features import table as features
    from database.ml.model_store import table as framework
    from database.periods.table import table as periods
    from database.places.table import table as geo
    from database.transition.timezone.table import table as zones
    path = tmp_path / "t.db"
    with patch("database.connection.DB_FILE", path):
        for t in (runs, framework, geo, overland, places, noise, periods, flights, zones, features, cells):
            t.init()
        noise.init_clean_view()
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.execute("INSERT INTO transition_timezone (transitioned_at, from_tz, to_tz, from_offset, to_offset) "
                 "VALUES ('2029-12-01T00:00:00Z', 'UTC', 'UTC', '+00:00', '+00:00')")
    conn.commit()
    yield conn
    conn.close()


def at(day, hour=0):
    return datetime(2030, 1, 1, hour, tzinfo=timezone.utc) + timedelta(days=day - 1)


def date(day):
    return at(day).date().isoformat()


def fix(conn, day, where, hour=12, minute=0):
    conn.execute("INSERT INTO location_overland (device_id, timestamp, latitude, longitude) VALUES ('invented', ?, ?, ?)",
                 ((at(day, hour) + timedelta(minutes=minute)).strftime("%Y-%m-%dT%H:%M:%SZ"), *where))
    conn.commit()


def run(conn, as_of_day):
    assert runner.run_daily(conn=conn, as_of=at(as_of_day, 8), models=[SPEC])["loc_novelty"] == "model"


def scores(conn, key="new", source="model"):
    return dict(conn.execute("SELECT ts_key, value FROM ml_predictions WHERE model = 'loc_novelty' AND key = ? "
                             "AND source = ? ORDER BY ts_key", (key, source)).fetchall())


def stored(conn):
    return [tuple(r) for r in conn.execute("SELECT * FROM ml_cell_days ORDER BY date, lat_i, lon_i")]


def frame(rows):
    return pd.DataFrame(rows, columns=data.COLUMNS)


def test_crossing_a_square_edge_is_not_new_ground(db):
    edge = 11111 * model.CELL_DEG
    fix(db, 1, (edge - 0.00001, -150.0))
    fix(db, 2, (edge + 0.00001, -150.0))
    run(db, 3)
    assert scores(db) == {date(1): 1.0, date(2): 0.0}
    assert scores(db, source="simple")[date(2)] == 1.0      # the simple method has no neighbour rule


@pytest.mark.parametrize("lat, lon", [(0.0, -140.0), (47.0, -150.0), (-70.0, -140.0), (-36.8, -140.0)])
def test_ground_just_beside_a_square_is_in_its_neighbourhood(lat, lon):
    for i in range(20):
        a_lat, a_lon = lat + i * 0.00013, lon - i * 0.00017
        around = set(model.neighbourhood(*model.cell(a_lat, a_lon)))
        for bearing in range(0, 360, 45):
            north = 45 * math.cos(math.radians(bearing)) / 111_320
            east = 45 * math.sin(math.radians(bearing)) / (111_320 * math.cos(math.radians(a_lat)))
            assert model.cell(a_lat + north, a_lon + east) in around


def test_routine_occasional_and_new():
    rows = [(date(d), 100, 100, 1) for d in range(1, 7)]
    rows += [(date(7), 100, 100, 1), (date(7), 101, 100, 1), (date(7), 5000, 5000, 1)]
    found = model.shares(frame(rows), {date(1), date(2), date(5), date(6), date(7)})
    assert found[date(1)]["new"] == 1.0
    assert found[date(2)]["occasional"] == 1.0 and found[date(5)]["occasional"] == 1.0
    assert found[date(6)]["routine"] == 1.0
    assert found[date(7)] == pytest.approx({"new": 1 / 3, "occasional": 0.0, "routine": 2 / 3})


def test_fixes_during_a_flight_are_left_out(db):
    fix(db, 1, HERE, hour=8)
    fix(db, 1, AWAY, hour=12)
    db.execute("INSERT INTO flights (origin_iata, destination_iata, departed_at, arrived_at) VALUES ('AAA', 'BBB', ?, ?)",
               (f"{date(1)}T11:00:00Z", f"{date(1)}T13:00:00Z"))
    db.commit()
    run(db, 2)
    assert [r[0:2] for r in stored(db)] == [model.cell(*HERE)]


def test_sitting_still_does_not_change_the_score(db):
    fix(db, 1, HERE)
    fix(db, 2, HERE)
    fix(db, 2, AWAY, hour=13)
    for minute in range(1, 40):
        fix(db, 2, HERE, minute=minute)
    run(db, 3)
    assert scores(db)[date(2)] == 0.5


def test_rebuilding_a_window_equals_a_full_rebuild(db):
    fake_trip.load(db, fake_trip.make_trip())
    run(db, 30)
    run(db, 62)                                            # carries on from where the table ended
    db.execute("INSERT INTO flights (origin_iata, destination_iata, departed_at, arrived_at) VALUES ('AAA', 'BBB', ?, ?)",
               (f"{date(58)}T08:00:00Z", f"{date(58)}T20:00:00Z"))
    db.commit()
    run(db, 62)                                            # recounts the last week only
    keys = ("new", "occasional", "routine")
    cells, split = stored(db), [scores(db, k) for k in keys]
    db.execute("DELETE FROM ml_cell_days")
    db.execute("DELETE FROM ml_predictions")
    db.commit()
    run(db, 62)
    assert stored(db) == cells and [scores(db, k) for k in keys] == split
    assert len(split[0]) == 60


def test_a_day_left_without_squares_loses_its_score(db):
    fix(db, 1, HERE)
    fix(db, 2, AWAY)
    fix(db, 3, HERE)
    run(db, 4)
    db.execute("DELETE FROM location_overland WHERE latitude = ?", (AWAY[0],))
    db.commit()
    run(db, 4)
    for source in ("model", "simple"):
        assert list(scores(db, source=source)) == [date(1), date(3)]
    assert list(scores(db, "routine")) == [date(1), date(3)]


def test_a_backfill_reaches_days_the_daily_run_no_longer_recounts(db):
    for day in range(1, 31):
        fix(db, day, HERE)
    run(db, 31)
    fix(db, 5, AWAY, hour=13)                              # a late upload
    run(db, 31)
    assert scores(db)[date(5)] == 0.0
    assert data.recount_from(db, date(5)) == 26
    run(db, 31)
    assert scores(db)[date(5)] == 0.5 and len(scores(db)) == 30


def test_a_backfill_keeps_the_days_whose_gps_is_gone(db):
    for day in range(1, 11):
        fix(db, day, HERE)
    run(db, 11)
    db.execute("DELETE FROM location_overland WHERE timestamp < ?", (f"{date(4)}T00:00:00Z",))
    db.commit()
    assert data.recount_from(db, date(1)) == 6             # days 5 to 10
    run(db, 11)
    assert len(stored(db)) == 10 and len(scores(db)) == 10


def test_nothing_to_count_without_gps(db):
    assert runner.run_daily(conn=db, as_of=at(3), models=[SPEC])["loc_novelty"] == "waiting"


def test_records_by_leg_leave_out_the_warm_up(db):
    for day in range(1, 41):
        fix(db, day, (10.0 + day * 0.01, -150.0) if day in (5, 35, 38) else HERE)
        db.execute("INSERT INTO ml_day_facts (date, country_code, feature_version) VALUES (?, ?, 1)",
                   (date(day), "AA" if day < 37 else "BB"))
    db.commit()
    run(db, 41)
    found = data.records(db, top=1)
    assert found["total_cells"] == 4 and found["warmup_until"] == date(28)
    assert [(leg["country_code"], leg["days"]) for leg in found["legs"]] == [
        ("AA", [(date(35), 1.0)]), ("BB", [(date(38), 1.0)])]


def test_the_daily_summary_reads_the_score_only_when_live(db):
    from scheduled_tasks.daily_summary import location
    fix(db, 1, HERE)
    run(db, 2)
    with patch.object(location, "get_value", return_value="shadow"):
        assert location._novelty(db, {"date": date(1)}) == {"novelty_score": None}
    with patch.object(location, "get_value", return_value="live"):
        assert location._novelty(db, {"date": date(1)}) == {"novelty_score": 1.0}
        assert location._novelty(db, {"date": date(9)}) == {"novelty_score": None}
