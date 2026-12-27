"""The learned trip phase model and its cards, on invented days only."""
import json
import sqlite3
from datetime import date, datetime, timedelta, timezone
from itertools import product
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest

from database.ml import trip_states
from database.review import ml_phase_change as cards
from database.review import service
from ml.location.phases import data, model
from ml.nn import hmm


def day(n: int) -> str:
    return (date(2030, 1, 1) + timedelta(days=n)).isoformat()


def frames(n=150, seed=1):
    """Thirty-day blocks, alternately based in one place and on the road."""
    rng = np.random.default_rng(seed)
    rows = []
    for i in range(n):
        road = (i // 30) % 2 == 1
        first = day(i - i % 30)
        rows.append({"date": day(i), "transit": 0, "rule": "moving" if road else "settled",
                     "confirmed": "moving" if road else "settled", "stretch": first,
                     "hours_away": rng.normal(12 if road else 3, 1), "max_km": abs(rng.normal(200 if road else 4, 2)),
                     "base_changed": float(rng.random() < (0.8 if road else 0.0)),
                     "places": rng.poisson(6 if road else 2), "first_places": rng.poisson(4 if road else 0.2),
                     "novelty": rng.normal(0.7 if road else 0.1, 0.05), "spend": rng.normal(0.8 if road else 0.0, 0.2),
                     "sleep": np.nan if i % 7 == 0 else rng.normal(7, 0.5), "mood": np.nan})
    return {"days": pd.DataFrame(rows, columns=model.COLUMNS),
            "static_states": pd.DataFrame(columns=model.STATE_COLUMNS)}


def test_a_missing_value_says_nothing():
    means, var = np.array([[0.0, 0.0], [1.0, 5.0]]), np.ones((2, 2))
    both = hmm.emission_log(np.array([[1.0, np.nan]]), means, var)
    one = hmm.emission_log(np.array([[1.0]]), means[:, :1], var[:, :1])
    assert np.allclose(both, one)
    assert np.allclose(hmm.emission_log(np.array([[np.nan, np.nan]]), means, var), 0.0)


def test_smoothing_matches_brute_force():
    rng = np.random.default_rng(0)
    logb, start = np.log(rng.random((4, 3))), np.array([0.5, 0.3, 0.2])
    trans = rng.random((3, 3))
    trans /= trans.sum(axis=1, keepdims=True)
    total, gamma = 0.0, np.zeros((4, 3))
    for path in product(range(3), repeat=4):
        p = start[path[0]] * np.prod([trans[a, b] for a, b in zip(path, path[1:])])
        p *= np.exp(sum(logb[t, s] for t, s in enumerate(path)))
        total += p
        gamma[range(4), path] += p
    got, _, loglik = hmm.smooth(logb, start, trans)
    assert np.allclose(got, gamma / total) and loglik == pytest.approx(np.log(total))


@pytest.fixture(scope="module")
def trained(tmp_path_factory):
    out = tmp_path_factory.mktemp("hmm")
    f = frames()
    with pytest.MonkeyPatch.context() as m:           # a smaller search: the Pi and CI are slow at it
        m.setattr(model, "STATES", range(2, 4))
        m.setattr(model, "SEEDS", 2)
        yield out, f, model.train(f, out)


def test_training_finds_the_two_kinds_of_day_and_is_judged_on_confirmed_stretches(trained):
    _, _, result = trained
    assert result.scores["phase_agreement"] > 0.8 and result.scores["stretches"] >= 1
    assert result.simple_scores["phase_agreement"] == 1.0 and result.simple_scores["delay_days"] == 0


def test_the_past_reading_does_not_change_when_later_days_arrive(trained):
    out, f, _ = trained
    short = {**f, "days": f["days"].iloc[:100]}
    a = {r["ts_key"]: r["past_state"] for r in model.predict(out / model.ARTEFACT, short)[1:]}
    b = {r["ts_key"]: r["past_state"] for r in model.predict(out / model.ARTEFACT, f)[1:]}
    assert all(b[d] == s for d, s in a.items())


def test_a_retrain_keeps_the_numbers_of_the_states(trained, tmp_path):
    out, f, _ = trained
    states = model.predict(out / model.ARTEFACT, f)[0]["states"]
    known = pd.DataFrame([{"state": s["state"] + 10, "phase": "", **s["averages"]} for s in states],
                         columns=model.STATE_COLUMNS).astype({k: float for k in model.FEATURES})
    later = frames(n=170, seed=2)
    model.train({**later, "static_states": known}, tmp_path)
    again = model.predict(tmp_path / model.ARTEFACT, later)[0]["states"]
    old = {round(s["averages"]["hours_away"]): s["state"] + 10 for s in states}
    for s in again:
        near = min(old, key=lambda k: abs(k - s["averages"]["hours_away"]))
        if abs(near - s["averages"]["hours_away"]) < 1:
            assert s["state"] == old[near]


def test_runs_under_three_days_join_their_neighbour():
    rows = [{"ts_key": day(i), "full_state": s} for i, s in enumerate([2, 1, 1, 1, 2, 2, 1, 1, 1, 1])]
    assert data._dropped_short(rows) == [[1, day(0), day(9), 10]]


@pytest.fixture
def db(tmp_path):
    from database.location.known_places.table import table as places
    from database.ml.features import table as features
    from database.ml.model_store import table as store
    from database.ml.table import table as ml
    from database.places.table import table as geo
    from database.review.actions import table as actions
    from database.review.queue import table as queue
    from database.transition.timezone.table import table as zones
    path = tmp_path / "t.db"
    with patch("database.connection.DB_FILE", path):
        for t in (geo, places, zones, features, ml, store, queue, actions, trip_states.table):
            t.init()
        conn = sqlite3.connect(path)
        conn.row_factory = sqlite3.Row
        conn.execute("INSERT INTO transition_timezone (transitioned_at, from_tz, to_tz, from_offset, to_offset) "
                     "VALUES ('2029-12-01T00:00:00Z', 'UTC', 'UTC', '+00:00', '+00:00')")
        conn.commit()
        yield conn
        conn.close()


def test_a_day_spent_at_base_is_seen_and_time_away_counts_named_places(db):
    for i, (at_base, known, other) in enumerate([(24, 0, 0), (10, 6, 2), (0, 0, 0)]):
        db.execute("INSERT INTO ml_day_facts (date, base_lat, base_lon, base_carried, was_in_transit, hours_base, "
                   "hours_known, hours_other, places_visited, first_time_places, max_km_from_base, coverage_pct, "
                   "feature_version) VALUES (?, 10, -150, 0, 0, ?, ?, ?, 1, 0, 2, 0, 2)", (day(i), at_base, known, other))
    db.execute("CREATE TABLE daily_summary (date TEXT, spend_gbp REAL, spend_complete INTEGER, sleep_hours REAL, "
               "avg_valence REAL)")
    db.commit()
    days = data.build(db, datetime(2030, 3, 1, tzinfo=timezone.utc))["days"]
    assert days["hours_away"].tolist()[:2] == [0, 8] and np.isnan(days["hours_away"].iloc[2])
    assert days["places"].tolist()[0] == 1


def test_store_keeps_shadow_out_of_segments_and_a_card_names_a_state(db, trained):
    out, f, _ = trained
    rows = model.predict(out / model.ARTEFACT, f)
    with patch.object(data, "get_value", return_value="shadow"):
        data.store(db, None, rows)
        db.commit()
    assert db.execute("SELECT COUNT(*) FROM ml_segments").fetchone()[0] == 0
    assert db.execute("SELECT COUNT(*) FROM ml_trip_days").fetchone()[0] == 150
    found = [s for s in trip_states.states(db) if s["active"] and s["n_days"] >= 3]
    assert cards.raise_state_cards(db) == len(found) >= 2
    assert cards.raise_state_cards(db) == 0
    item = dict(db.execute("SELECT * FROM review_queue ORDER BY id LIMIT 1").fetchone())
    done = service.perform(db, item["id"], "rename", {"name": "Invented days"})
    state = json.loads(item["payload"])["state"]
    assert next(s for s in trip_states.states(db) if s["state_id"] == state)["name"] == "Invented days"
    with patch.object(data, "get_value", return_value="live"):
        data.store(db, None, rows)
        db.commit()
    assert db.execute("SELECT COUNT(*) FROM ml_segments WHERE source = 'hmm'").fetchone()[0] >= 2
    service.undo(db, done["action_id"])
    assert next(s for s in trip_states.states(db) if s["state_id"] == state)["name"] is None
