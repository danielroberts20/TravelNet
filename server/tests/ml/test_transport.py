"""The transport mode model (loc_transport). Invented journeys only."""
import itertools
import json
import sqlite3
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest

import database.connection as connection
from ml.core import store
from ml.location.transport import data, model
from ml.location.transport.spec import SPEC
from ml.nn.hmm import viterbi

T0 = datetime(2030, 1, 1, 9, tzinfo=timezone.utc)
# speed (km/h) and motion that tell the invented types apart
KINDS = {"walk": (5, "walking", "walk"), "car": (50, "driving", "road"), "train": (110, "stationary", "road"),
         "bus": (25, "driving", "cycle"), "run": (11, "running", "run")}


def iso(t: datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def journey(n: int, kind: str, label: str = "", workout: int = 0, start: datetime | None = None, rng=None) -> dict:
    speed, motion, rule = KINDS[kind]
    start = start or T0 + timedelta(days=n // 4, hours=2 * (n % 4))
    jitter = 1 + (rng.uniform(-0.1, 0.1) if rng is not None else 0)
    row = {name: 0.0 for name in model.FEATURES}
    row.update(distance_m=speed * jitter * 250, duration_mins=15.0, mean_kph=speed * jitter, p90_kph=speed * jitter * 1.2,
               top_kph=speed * jitter * 1.3, fixes_per_min=6.0)
    row[f"motion_{motion}"] = 1.0
    return {"date": start.strftime("%Y-%m-%d"), "start_ts": iso(start), "end_ts": iso(start + timedelta(minutes=15)),
            "rule_mode": rule, "label": label, "from_workout": workout, "recent": 0, **row}


def frame(rows) -> dict:
    return {"journeys": pd.DataFrame(rows, columns=model.COLUMNS)}


def training_rows(per_kind: int = 30) -> list[dict]:
    rng = np.random.default_rng(0)
    kinds = ["car", "train", "walk"] * per_kind
    return [journey(i, k, label=k, rng=rng) for i, k in enumerate(kinds)]


def test_viterbi_matches_brute_force_with_a_cost_per_step():
    rng = np.random.default_rng(1)
    for _ in range(50):
        steps, states = int(rng.integers(1, 6)), int(rng.integers(2, 4))
        scores, cost = rng.normal(size=(steps, states)), rng.uniform(0, 2, size=steps)

        def total(path):
            return (sum(scores[i, s] for i, s in enumerate(path))
                    - sum(cost[i] for i in range(1, steps) if path[i] != path[i - 1]))

        best = max(itertools.product(range(states), repeat=steps), key=total)
        assert total(viterbi(scores, cost)) == pytest.approx(total(best))


def test_rare_vehicles_fold_into_road_and_rare_walks_do_not():
    labels = ["car"] * 25 + ["train"] * 20 + ["bus"] * 5 + ["boat"] + ["walk"] * 40 + ["run"] * 3
    classes = model.learned_classes(labels)
    assert classes == ["walk", "car", "train", "road"]
    assert model.target("bus", classes) == model.target("boat", classes) == "road"
    assert model.target("run", classes) is None
    assert model.learned_classes(["car"] * 25) == ["car"]


CLASSES = ["car", "train", "walk"]


def decided(kinds_and_starts, chances, labels=None):
    rows = [journey(0, k, label=(labels or {}).get(i, ""), start=T0 + timedelta(minutes=m))
            for i, (k, m) in enumerate(kinds_and_starts)]
    return [mode for mode, _, _ in model.decide(pd.DataFrame(rows), np.array(chances), CLASSES)]


SURE_TRAIN, UNSURE_CAR, WALK = [0.05, 0.9, 0.05], [0.55, 0.4, 0.05], [0.02, 0.03, 0.95]


def test_a_ride_split_by_a_short_halt_is_smoothed_to_one_type():
    ride = [("train", 0), ("car", 19), ("train", 38)]
    assert decided(ride, [SURE_TRAIN, UNSURE_CAR, SURE_TRAIN]) == ["train", "train", "train"]


def test_a_walk_or_a_long_gap_ends_the_chain():
    assert decided([("train", 0), ("walk", 19), ("car", 38)], [SURE_TRAIN, WALK, UNSURE_CAR]) == ["train", "walk", "car"]
    assert decided([("train", 0), ("car", 120)], [SURE_TRAIN, UNSURE_CAR]) == ["train", "car"]


def test_an_answered_journey_holds_its_neighbours_and_an_unlearned_run_keeps_the_rule():
    assert decided([("train", 0), ("car", 16)], [SURE_TRAIN, UNSURE_CAR], {0: "train"}) == ["train", "train"]
    assert decided([("run", 0)], [UNSURE_CAR]) == ["run"]


def test_each_week_is_scored_on_earlier_days_only():
    journeys = model._text(frame(training_rows())["journeys"])
    seen = []
    real = model.fit

    def spy(rows, classes):
        seen.append(rows["date"].max())
        return real(rows, classes)

    with patch.object(model, "fit", spy), patch.object(model, "decide", wraps=model.decide) as decide:
        actual, predicted, rules, commonest = model.walk_forward(journeys, model.learned_classes(journeys["label"]))
    assert actual and len(actual) == len(predicted) == len(rules) == len(commonest)
    for last_trained, call in zip(seen, decide.call_args_list):
        hidden = call.args[0]
        assert not (hidden.loc[hidden["date"] > last_trained, "label"] != "").any()


def test_it_learns_beats_the_speed_rules_and_predicts(tmp_path):
    pytest.importorskip("skl2onnx")
    pytest.importorskip("onnxruntime")
    rows = training_rows()
    result = model.train(frame(rows), tmp_path)
    assert result.scores["mode_f1"] > result.simple_scores["mode_f1"] >= result.simple_scores["rules_f1"]
    assert result.scores["n_car"] and "f1_train" in result.scores
    new = journey(500, "train")
    new["recent"] = 1
    found = model.predict(tmp_path / result.artefact, frame(rows + [new]))
    assert [(r["mode"], r["value"], r["source"]) for r in found] == [("train", "train", "model")]


def test_the_simple_method_reads_road_as_the_commonest_vehicle():
    rows = [journey(0, "car", label="car"), journey(1, "train"), journey(2, "walk")]
    assert [r["mode"] for r in model.simple(frame(rows))] == ["car", "walk"]


@pytest.fixture
def db(tmp_path):
    from database.location.overland.table import table as overland
    from database.location.known_places.table import table as places
    from database.location.noise.table import table as noise
    from database.health.workouts.table import table as workouts
    from database.ml.location_segments import table as segments
    from database.ml.model_store import table as framework
    from database.ml.correlations import table as runs
    from database.periods.table import table as periods
    from database.transition.country.table import table as countries
    from database.transition.timezone.table import table as zones
    path = tmp_path / "t.db"
    with patch.object(connection, "DB_FILE", path):
        for t in (overland, places, noise, periods, countries, zones, segments, runs, framework, workouts):
            t.init()
        conn = sqlite3.connect(path)
        conn.row_factory = sqlite3.Row
        conn.execute("INSERT INTO transition_timezone (transitioned_at, from_tz, to_tz, from_offset, to_offset) "
                     "VALUES ('2029-01-01T00:00:00Z', NULL, 'UTC', NULL, '+00:00')")
        conn.commit()
        yield conn
        conn.close()


def segment(conn, n: int, kind: str, source: str = "rule", mode: str | None = None) -> dict:
    row = journey(n, kind)
    features = {"rule_mode": row["rule_mode"], "duration_mins": 15, "n_fixes": 90, "motion": {KINDS[kind][1]: 1.0},
                **{f: row[f] for f in model.FEATURES[:10]}}
    conn.execute("INSERT INTO ml_location_segments (start_ts, end_ts, mode, source, features_json) VALUES (?,?,?,?,?)",
                 (row["start_ts"], row["end_ts"], mode or row["rule_mode"], source, json.dumps(features)))
    return row


def answer(conn, row: dict, value: str):
    conn.execute("INSERT INTO ml_labels (kind, ref_key, start_ts, end_ts, value, source) "
                 "VALUES ('ml_journey_mode', ?, ?, ?, ?, 'review')", (row["start_ts"], row["start_ts"], row["end_ts"], value))


def modes(conn) -> list[tuple]:
    return [tuple(r) for r in conn.execute("SELECT mode, source FROM ml_location_segments ORDER BY start_ts")]


def test_labels_and_workouts_teach_the_journeys(db):
    segment(db, 0, "car", "label", "car")
    walked = segment(db, 1, "walk")
    db.execute("INSERT INTO workouts (id, name, start_ts, end_ts, duration_s) VALUES ('w', 'Outdoor Walk', ?, ?, 900)",
               (walked["start_ts"], walked["end_ts"]))
    built = data.build(db, T0 + timedelta(days=3))["journeys"]
    assert list(built["label"]) == ["car", "walk"] and list(built["from_workout"]) == [0, 1]
    assert list(built["motion_driving"]) == [1.0, 0.0] and list(built["recent"]) == [1, 1]
    gate = data.gate(db)
    assert not gate.can_train and gate.can_show and "0 answered" in gate.reason


def test_an_answer_beats_the_model_and_the_model_beats_the_rule_only_when_live(db):
    first = segment(db, 0, "car", "label", "bus")
    second = segment(db, 1, "train")
    guesses = [{"start_ts": r["start_ts"], "end_ts": r["end_ts"], "mode": "train", "confidence": 0.9, "source": "model"}
               for r in (first, second)]
    with patch.object(data, "get_value", return_value="shadow"):
        data.store(db, 7, guesses)
    assert modes(db) == [("bus", "label"), ("road", "rule")]
    with patch.object(data, "get_value", return_value="live"):
        data.store(db, 7, guesses)
        assert modes(db) == [("bus", "label"), ("train", "model")]
        data.store(db, None, guesses)                       # the simple method is serving
    assert modes(db) == [("bus", "label"), ("road", "rule")]


def test_a_later_answer_is_folded_into_the_class_the_model_knows(db):
    row = segment(db, 0, "train")
    run = store.start_run(db, SPEC)
    store.finish_run(db, run, params_json=json.dumps({"classes": ["car", "road"]}))
    answer(db, row, "boat")
    pending = [{"id": 1, "ts_key": row["start_ts"], "key": row["end_ts"]}]
    assert data.actuals(db, pending) == {1: ("road", None)}


def test_a_text_guess_is_recorded_once_and_scored_when_answered(db):
    row = segment(db, 0, "train")
    guess = [{"ts_key": row["start_ts"], "key": row["end_ts"], "value": "train"}]
    store.record_predictions(db, SPEC, None, guess, "simple")
    store.record_predictions(db, SPEC, None, [{**guess[0], "value": "car"}], "simple")
    answer(db, row, "train")
    assert store.fill_actuals(db, SPEC) == 1
    assert [tuple(r) for r in db.execute("SELECT value, actual FROM ml_predictions")] == [("train", "train")]
