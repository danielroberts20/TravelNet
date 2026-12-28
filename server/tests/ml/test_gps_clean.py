"""GPS cleaning (ml/location/gps_clean) and the Viterbi search it uses. All positions are invented."""
import itertools
import json
import sqlite3
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import numpy as np
import pytest

from ml.location.gps_clean import data, model as m
from ml.nn.hmm import viterbi

DAY0 = datetime(2026, 1, 10, tzinfo=timezone.utc).timestamp()
LAT, LON = 10.0, 20.0
PARAMS = {"still": {"mean": [-2.5, -2.8], "sd": [0.8, 0.6], "motion": [-2.0] * 7},
          "moving": {"mean": [0.2, 0.2], "sd": [0.6, 0.5], "motion": [-2.0] * 7}, "threshold": 0.5, "id": "test"}


def fixes(x, y=None, speed=None, dt=6, start=DAY0, motion=4):
    """Fixes from metres east and north of a fixed point."""
    x = np.asarray(x, float)
    n = len(x)
    y = np.zeros(n) if y is None else np.asarray(y, float)
    return m.Fixes(np.arange(1, n + 1), start + dt * np.arange(n), LAT + y / m.M_PER_DEG,
                   LON + x / (m.M_PER_DEG * np.cos(np.radians(LAT))), np.full(n, 8.0),
                   np.zeros(n) if speed is None else np.asarray(speed, float), np.full(n, motion), np.zeros(n),
                   np.full(n, 5.0), np.ones(n))


def drift(n, seed=0, size=6.0):
    """A slow wander around zero, as an indoor phone records it."""
    rng, out = np.random.default_rng(seed), np.zeros(n)
    for i in range(1, n):
        out[i] = 0.95 * out[i - 1] + rng.normal(0, size * 0.3)
    return out


def shop_trip(still=200, out=60):
    """Still, a walk of ``out`` fixes at 1.3 m/s and back, still again."""
    step = 1.3 * 6
    way = np.r_[np.arange(1, out + 1), np.arange(out - 1, -1, -1)] * step
    x = np.r_[drift(still, 1), way, drift(still, 2)]
    return fixes(x, speed=np.r_[np.zeros(still), np.full(len(way), 1.3), np.zeros(still)])


class TestViterbi:
    def test_matches_brute_force(self):
        rng = np.random.default_rng(3)
        for _ in range(20):
            scores, cost = rng.normal(size=(7, 3)), rng.uniform(0, 2, 7)
            def total(path):
                return sum(scores[i][s] for i, s in enumerate(path)) - sum(
                    cost[i] for i in range(1, 7) if path[i] != path[i - 1])
            best = max(itertools.product(range(3), repeat=7), key=total)
            assert total(viterbi(scores, cost)) == pytest.approx(total(best))

    def test_empty(self):
        assert viterbi([], []) == []


class TestModel:
    @pytest.mark.parametrize("raw,name", [('["driving", "stationary"]', "driving,stationary"), ('["walking"]', "walking"),
                                          (None, ""), ("", ""), ('["driving"]', "driving"), ('["running"]', "running")])
    def test_motion_code(self, raw, name):
        assert m.MOTIONS[m.motion_code(raw)] == name

    def test_drift_becomes_one_point(self):
        f = fixes(drift(400), drift(400, 9))
        c = m.clean(f, PARAMS)
        every = np.ones(len(f), bool)
        assert (c.state == m.STILL).all()
        assert m.path_metres(f.t, f.lat, f.lon, every) > 500
        assert m.path_metres(f.t, c.lat, c.lon, every) == 0

    def test_short_walk_out_and_back_is_kept(self):
        f = shop_trip()
        c = m.clean(f, PARAMS)
        assert not c.spike.any()
        reach = m.metres(c.lat, c.lon, LAT, LON).max()
        assert reach == pytest.approx(60 * 1.3 * 6, rel=0.02)

    def test_one_fix_spike(self):
        x = np.zeros(50)
        x[25] = 300
        assert np.flatnonzero(m.spikes(fixes(x))).tolist() == [25]

    def test_spike_of_several_fixes(self):
        x = np.zeros(60)
        x[20:28] = 200 + np.arange(8)
        assert np.flatnonzero(m.spikes(fixes(x))).tolist() == list(range(20, 28))

    def test_a_fast_trip_the_speed_explains_is_no_spike(self):
        x = np.zeros(60)
        x[20:28] = 100
        assert not m.spikes(fixes(x, speed=np.full(60, 15.0))).any()

    def test_moving_away_for_good_is_no_spike(self):
        assert not m.spikes(fixes(np.r_[np.zeros(30), np.full(30, 400)])).any()

    def test_a_spike_does_not_pull_the_still_point(self):
        x = np.zeros(50)
        x[25] = 300
        c = m.clean(fixes(x), PARAMS)
        assert m.metres(c.lat[~c.spike], c.lon[~c.spike], LAT, LON).max() < 1

    def test_two_places_are_not_merged(self):
        f = fixes(np.r_[np.zeros(100), np.full(100, 200)])
        lat, lon = m.collapse(f, np.zeros(200, int), np.ones(200, bool))
        assert m.metres(lat[0], lon[0], lat[-1], lon[-1]) == pytest.approx(200, rel=0.01)

    @pytest.mark.parametrize("n", [0, 1, 2])
    def test_tiny_windows(self, n):
        c = m.clean(fixes(np.zeros(n)), PARAMS)
        assert len(c.lat) == n and m.features(fixes(np.zeros(n))).shape == (n, 18)


@pytest.fixture
def db():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript("""
        CREATE TABLE location_overland (id INTEGER PRIMARY KEY, timestamp TEXT, latitude REAL, longitude REAL,
            horizontal_accuracy REAL, speed REAL, motion TEXT, altitude REAL, vertical_accuracy REAL, wifi_ssid TEXT);
        CREATE TABLE location_noise (overland_id INTEGER);
        CREATE VIEW location_overland_cleaned AS SELECT * FROM location_overland o
            WHERE NOT EXISTS (SELECT 1 FROM location_noise n WHERE n.overland_id = o.id);
        CREATE TABLE health_quantity (timestamp TEXT, metric TEXT, value REAL);
        CREATE TABLE health_sleep (start_ts TEXT, end_ts TEXT, stage TEXT);
        CREATE TABLE place_visits_cleaned (arrived_at TEXT, departed_at TEXT);
        CREATE TABLE workout_route (timestamp TEXT, latitude REAL, longitude REAL, horizontal_accuracy REAL);
    """)
    fake = MagicMock()
    fake.__enter__.return_value, fake.__exit__.return_value = conn, False
    with patch("database.location.clean.table.get_conn", return_value=fake):
        from database.location.clean.table import table
        table.init()
    conn.execute("CREATE TABLE location_hours (hour TEXT PRIMARY KEY)")
    return conn


def add(conn, f, first_id=1, motion='["walking"]'):
    conn.executemany("INSERT INTO location_overland VALUES (?,?,?,?,?,?,?,?,?,?)",
                     [(first_id + i, data._iso(f.t[i]), f.lat[i], f.lon[i], f.acc[i], f.speed[i],
                       motion if f.speed[i] > 0 else None, 0.0, 5.0, "x") for i in range(len(f))])


def add_health(conn, hour, steps, km, day=DAY0):
    ts = data._iso(day + hour * 3600)
    conn.executemany("INSERT INTO health_quantity VALUES (?,?,?)",
                     [(ts, "Step Count", steps), (ts, "Walking + Running Distance", km)])


def add_sleep(conn, hour, hours, day=DAY0, stage="Core"):
    conn.execute("INSERT INTO health_sleep VALUES (?,?,?)",
                 (data._iso(day + hour * 3600), data._iso(day + (hour + hours) * 3600), stage))


def day_with_trip(conn):
    f = shop_trip()
    f.t += 10 * 3600
    add(conn, f)
    add_health(conn, 10, 2500, 1.0)
    add_health(conn, 24, 0, 0)                       # the next day has begun: this one's steps are complete
    conn.execute("INSERT INTO place_visits_cleaned VALUES (?, NULL)", (data._iso(DAY0),))
    return f


class TestData:
    def test_window_writes_track_and_score_and_leaves_gps_alone(self, db):
        f = day_with_trip(db)
        before = db.execute("SELECT * FROM location_overland").fetchall()
        db.executemany("INSERT INTO location_hours VALUES (?)", [("2026-01-09T23",), ("2026-01-10T00",), ("2026-01-10T23",), ("2026-01-11T00",)])
        for _ in range(2):                           # a second run replaces, never doubles
            out = data.run_window(db, DAY0, DAY0 + data.DAY, PARAMS)
        assert out == {"days": 1, "fixes": len(f), "spikes": 0}
        assert db.execute("SELECT COUNT(*) FROM location_track_clean").fetchone()[0] == len(f)
        assert [r[0] for r in db.execute("SELECT hour FROM location_hours")] == ["2026-01-09T23", "2026-01-11T00"]   # the day's are stale
        row = db.execute("SELECT * FROM location_clean_days").fetchone()
        assert (row["trips"], row["trips_kept"]) == (1, 1)
        assert row["foot_clean_m"] < row["foot_raw_m"] and row["pedometer_m"] == 1000
        assert db.execute("SELECT * FROM location_overland").fetchall() == before

    def test_flagged_fixes_are_left_out(self, db):
        day_with_trip(db)
        db.execute("INSERT INTO location_noise VALUES (5)")
        data.run_window(db, DAY0, DAY0 + data.DAY, PARAMS)
        assert db.execute("SELECT 1 FROM location_track_clean WHERE overland_id = 5").fetchone() is None

    def test_still_hour_counts_false_movement(self, db):
        f = fixes(drift(500), start=DAY0 + 3 * 3600)
        add(db, f)
        add_sleep(db, 2, 1.5)
        add_sleep(db, 3.4, 1)
        add_health(db, 12, 900, 0.5)
        add_health(db, 24, 0, 0)
        data.run_window(db, DAY0, DAY0 + data.DAY, PARAMS)
        row = db.execute("SELECT * FROM location_clean_days").fetchone()
        assert row["still_hours"] == 1 and row["still_raw_m"] > 100 and row["still_clean_m"] == 0

    def test_a_day_whose_steps_are_not_all_in_is_not_scored(self, db):
        add(db, fixes(drift(500), start=DAY0 + 15 * 3600))
        add_health(db, 9, 900, 0.5)                  # nothing after 09:00: the afternoon would read as lying still
        data.run_window(db, DAY0, DAY0 + data.DAY, PARAMS)
        row = db.execute("SELECT * FROM location_clean_days").fetchone()
        assert row["fixes"] == 500 and row["still_hours"] is None
        assert data.report(db, "2026-01-01")["days"] == 0

    @pytest.mark.parametrize("stage,x,asleep", [("Core", 0, True), ("Awake", 0, False), ("Core", 7.8, False)])
    def test_only_an_hour_slept_in_one_spot_is_still(self, db, stage, x, asleep):
        add_sleep(db, 0, 1, stage=stage)             # 7.8 m a fix: slept on a bus
        f = fixes(np.arange(500) * x)
        assert data.still_hours(f, data.load_asleep(db, DAY0, DAY0 + data.DAY)).all() == asleep

    def test_no_steps_do_not_make_an_hour_still(self, db):
        add_health(db, 0, 0, 0)
        assert not data.still_hours(fixes(drift(500)), data.load_asleep(db, DAY0, DAY0 + data.DAY)).any()

    def test_steps_from_the_bucket_before_count(self):
        buckets = (np.array([DAY0]), np.array([800.0]))
        assert data._in_buckets(buckets, DAY0 + 3000, DAY0 + 3100) == 800
        assert data._in_buckets(buckets, DAY0 + 3700, DAY0 + 3800) == 0

    def test_fit_learns_still_from_moving(self, db, tmp_path):
        for d in range(3):
            start = DAY0 + d * data.DAY
            lying = fixes(drift(550, d) + np.where(np.arange(550) % 50 == 7, 60, 0), start=start + 2 * 3600)
            walk = fixes(np.arange(550) * 7.8, speed=np.full(550, 1.3), start=start + 10 * 3600)
            add(db, lying, d * 2000 + 1)
            add(db, walk, d * 2000 + 1001)
            add_health(db, 10, 5000, 4.0, start)
            add_sleep(db, 2, 1, start)
            db.executemany("INSERT INTO workout_route VALUES (?,?,?,5)",
                           [(data._iso(walk.t[i]), walk.lat[i], walk.lon[i]) for i in range(550)])
        params = data.fit(db, root=tmp_path)
        assert params["still"]["mean"][0] < params["moving"]["mean"][0]
        loaded, clf = data.load_model(tmp_path)
        assert loaded == json.loads(json.dumps(params)) and clf is not None
        f = shop_trip()
        assert set(m.clean(f, loaded, clf).state) == {m.STILL, m.MOVING}

    def test_a_changed_classifier_is_not_used(self, tmp_path):
        (tmp_path / "classifier.joblib").write_bytes(b"other")
        (tmp_path / "params.json").write_text(json.dumps({**PARAMS, "classifier_sha256": "0"}))
        params, clf = data.load_model(tmp_path)
        assert params["id"] == "test" and clf is None

    def test_off_and_not_fitted_do_nothing(self, tmp_path):
        with patch.object(data, "get_value", return_value="off"):
            assert data.run_recent() == {"mode": "off"}
        with patch.object(data, "get_value", return_value="shadow"), patch.object(data, "ROOT", tmp_path):
            assert "waiting" in data.run_recent()


def test_a_failure_does_not_stop_the_noise_flow():
    from scheduled_tasks import flag_location_noise as flow
    with patch.object(flow, "get_run_logger", return_value=MagicMock()), \
         patch.object(data, "run_recent", side_effect=RuntimeError("boom")):
        assert flow.clean_track.fn() == {"mode": "error", "error": "boom"}


def test_refresh_cleans_today_and_keeps_the_nightly_classifier_score(db, tmp_path, monkeypatch):
    f = fixes(drift(600))
    add(db, f)
    db.execute("INSERT INTO location_track_clean VALUES (600, 0, 0, 1, 1, 0.25)")
    db.commit()
    params = {"still": m.fit_state(m.signals(f), f.motion)}
    params["moving"] = m.fit_state(m.signals(shop_trip()), shop_trip().motion)
    (tmp_path / "params.json").write_text(json.dumps(params))
    monkeypatch.setattr(data, "ROOT", tmp_path)
    monkeypatch.setattr(data, "get_conn", lambda: MagicMock(wraps=db, close=lambda: None))
    now = datetime.fromtimestamp(float(f.t[-1]) + 60, timezone.utc)
    monkeypatch.setattr(data, "get_value", lambda *a: "live")
    assert data.refresh(now) == {"mode": "live", "fixes": 600}
    row = db.execute("SELECT latitude, spike, misplaced FROM location_track_clean WHERE overland_id = 600").fetchone()
    assert row[0] != 0 and row[1] == 0 and row[2] == 0.25
    monkeypatch.setattr(data, "get_value", lambda *a: "off")
    assert data.refresh(now) == {"mode": "off"}


def test_refresh_waits_for_a_fitted_model(tmp_path, monkeypatch):
    monkeypatch.setattr(data, "ROOT", tmp_path)
    monkeypatch.setattr(data, "get_value", lambda *a: "live")
    assert data.refresh()["waiting"] == "not fitted yet"
