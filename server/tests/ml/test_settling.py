"""The settling and jet lag model, on invented days only."""
import json
import sqlite3
from datetime import date, timedelta
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest

from database.ml import settling
from ml.location.settling import data, model

TAU, USUAL = 5.0, 50.0


def day(n: int) -> str:
    return (date(2030, 1, 1) + timedelta(days=n)).isoformat()


def frames(n_moves=5, noise=0.5, seed=1, every=60, jump=8.0):
    """A move every `every` days; after each one every measure starts `jump` off its usual level and wears off."""
    rng = np.random.default_rng(seed)
    starts = [20 + every * i for i in range(n_moves)]
    rows = []
    for i in range(starts[-1] + every):
        since = min((i - s for s in starts if i >= s), default=None)
        value = USUAL + (0.0 if since is None else jump * np.exp(-since / TAU))
        rows.append({"date": day(i), "transit": 0, **{m: value + rng.normal(0, noise) for m in model.MEASURES}})
    moves = [{"date": day(s), "before": s, "after": every, "shift_hours": 2.0} for s in starts]
    return {"days": pd.DataFrame(rows, columns=model.DAY_COLUMNS),
            "static_moves": pd.DataFrame(moves, columns=model.MOVE_COLUMNS)}


def curves(f, tmp_path):
    result = model.train(f, tmp_path)
    return result, {(r["move_date"], r["measure"]): r for r in model.predict(tmp_path / result.artefact, f)}


def test_recovers_a_known_curve(tmp_path):
    f = frames()
    result, rows = curves(f, tmp_path)
    row = rows[(day(20), "resting_hr")]
    assert row["tau_days"] == pytest.approx(TAU, rel=0.25)
    assert row["tau_low"] <= row["tau_days"] <= row["tau_high"]
    assert row["usual"] == pytest.approx(USUAL, abs=0.5) and row["jump"] == pytest.approx(8.0, abs=1.5)
    assert result.scores[model.METRIC] < result.simple_scores[model.METRIC]


def test_no_number_until_four_moves_count(tmp_path):
    _, rows = curves(frames(n_moves=3), tmp_path)
    assert all(r["tau_days"] is None and r["jump"] is None for r in rows.values())
    assert json.loads(rows[(day(20), "steps")]["points_json"])[0] == pytest.approx(USUAL + 8, abs=2)


def test_a_move_with_too_little_before_it_does_not_count(tmp_path):
    f = frames(n_moves=4)
    f["static_moves"].loc[0, "before"] = 1
    _, rows = curves(f, tmp_path)
    assert rows[(day(20), "hrv")]["counts"] == 0
    assert all(r["tau_days"] is None for r in rows.values())


def test_no_number_when_nothing_is_disturbed(tmp_path):
    _, rows = curves(frames(jump=0.0, noise=2.0), tmp_path)
    assert all(r["tau_days"] is None for r in rows.values())


def test_a_move_with_little_data_is_pulled_to_the_typical_jump(tmp_path):
    f = frames()
    days, last = f["days"], 20 + 60 * 4
    days.loc[last:, "steps"] = USUAL - 8.0 * np.exp(-np.arange(len(days) - last) / TAU)   # the opposite way
    full = curves(f, tmp_path)[1][(day(last), "steps")]["jump"]
    f["static_moves"].loc[4, "after"] = 4
    short = curves(f, tmp_path)[1][(day(last), "steps")]["jump"]
    assert full < 0 and short > full


def test_the_typical_jet_lag_grows_with_the_time_zone_change():
    jumps, n, shifts = np.array([1.0, -2.0]), np.array([30.0, 30.0]), np.array([3.0, -6.0])
    typical = model.typical_jump(model.JET_LAG, jumps, n, shifts)
    assert model.jump_for(model.JET_LAG, typical, 9.0) == pytest.approx(3.0)


def test_transit_days_are_left_out():
    f = frames(n_moves=1)
    f["days"].loc[20, "transit"] = 1
    first = model.readings(f["days"], f["static_moves"], "sleep_hours")[0]
    assert first["d"][0] == 1


def rows_for(stays):
    """stays: (country, days, base, phase) in order."""
    out = []
    for country, n, base, phase in stays:
        for _ in range(n):
            out.append({"date": day(len(out)), "country_code": country, "phase": phase,
                        "base_lat": None if base is None else 10.0 + base, "base_lon": 20.0})
    return out


def test_a_stopover_is_folded_into_the_next_arrival():
    rows = rows_for([("aa", 1, 0, "moving"), ("bb", 5, 1, "moving"), ("bb", 30, 2, "settled"),
                     ("cc", 3, 3, "moving"), ("dd", 30, 4, "settled")])
    assert [(m["date"], m["left"]) for m in data.find_moves(rows)] == [(day(1), day(0)), (day(39), day(35))]


def test_a_new_base_after_travelling_is_a_move_and_the_old_one_is_not():
    rows = rows_for([("aa", 30, 0, "settled"), ("aa", 10, 1, "moving"), ("aa", 20, 0, "settled"),
                     ("aa", 10, 1, "moving"), ("aa", 20, 2, "settled")])
    assert [(m["date"], m["left"]) for m in data.find_moves(rows)] == [(day(70), day(59))]


def test_a_move_ends_where_the_next_begins_and_time_zones_wrap():
    rows = rows_for([("aa", 20, 0, "settled"), ("bb", 30, 1, "settled"), ("cc", 30, 2, "settled")])
    offsets = {r["date"]: {"aa": 0.0, "bb": -7.0, "cc": 10.0}[r["country_code"]] for r in rows}
    moves = data.moves_frame(rows, offsets)
    assert list(moves["after"]) == [30, 30] and list(moves["before"]) == [20, 50]
    assert list(moves["shift_hours"]) == [-7.0, -7.0]                 # 17 hours ahead is 7 behind
    assert data._hours("-03:30") == -3.5


def test_store_replaces_the_curves(tmp_path):
    path = tmp_path / "t.db"
    with patch("database.connection.DB_FILE", path):
        settling.table.init()
    with sqlite3.connect(path) as conn:
        rows = model.simple(frames(n_moves=2))
        data.store(conn, None, rows)
        data.store(conn, 7, rows)
        assert conn.execute("SELECT COUNT(*), MIN(run_id), MAX(run_id) FROM ml_settling_curves").fetchone() == (14, 7, 7)


def test_health_from_before_the_trip_counts_as_time_before_a_move(tmp_path):
    path = tmp_path / "t.db"
    with patch("database.connection.DB_FILE", path):
        from database.health.sleep.table import table as sleep
        from database.health.table import table as quantity
        from database.places.table import table as geo
        from database.periods.table import table as periods
        from database.transition.timezone.table import table as zones
        for t in (geo, periods, zones, quantity, sleep):
            t.init()
    with sqlite3.connect(path) as conn:
        conn.row_factory = sqlite3.Row
        assert data.before_trip(conn, day(30)) == []
        conn.execute("INSERT INTO health_quantity (timestamp, metric, value, unit, source) "
                     "VALUES (?, 'Step Count', 9, 'count', 'invented')", (f"{day(10)}T09:00:00Z",))
        earlier = data.before_trip(conn, day(30))
        assert earlier[0] == day(11) and earlier[-1] == day(29)          # the first day is only part covered
    rows = rows_for([("aa", 1, 0, "moving"), ("bb", 30, 1, "moving")])
    assert data.moves_frame(rows, {})["before"].iloc[0] == 1
    assert data.moves_frame(rows, {}, day(-20))["before"].iloc[0] == 21
