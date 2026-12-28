"""The location model framework: contract, splits, promotion, fallback and the tables (ml/core/)."""
import sqlite3
from dataclasses import replace
from datetime import datetime, timezone
from unittest.mock import patch

import pandas as pd
import pytest

from ml.core import evaluate, registry, runner, store
from ml.core.spec import TrainResult
import dummy_model
import fake_trip

AS_OF = datetime(2030, 3, 2, tzinfo=timezone.utc)
DUMMY = dummy_model.SPEC


def _connect(path):
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    return conn


@pytest.fixture
def db(tmp_path):
    from database.location.known_places.table import table as places
    from database.location.overland.table import table as overland
    from database.ml.correlations import table as runs
    from database.ml.model_store import table as framework
    from database.flights.table import table as flights
    from database.location.noise.table import table as noise
    from database.ml.cells import table as cells
    from database.ml.features import table as features
    from database.periods.table import table as periods
    from database.places.table import table as geo
    from database.location.sub_places.table import table as subs
    from database.transition.timezone.table import table as zones
    from database.ml.place_types import table as types
    from database.transaction.table import table as money
    from database.health.workouts.table import table as workouts
    from database.ml.location_segments import table as segments
    from database.ml.destination_profiles import table as destinations
    from database.ml.settling import table as settling
    from database.ml.table import table as ml
    from database.ml.trip_states import table as trip
    from database.ml.day_embeddings import table as embeddings
    from database.summary.table import table as summary
    path = tmp_path / "t.db"
    with patch("database.connection.DB_FILE", path):
        for t in (runs, framework, geo, overland, places, noise, periods, flights, zones, features, cells, subs, types, money,
                  workouts, segments, ml, trip, settling, summary, destinations, embeddings):
            t.init()
        noise.init_clean_view()
    conn = _connect(path)
    fake_trip.load(conn, fake_trip.make_trip())
    yield conn
    conn.close()


def _train(db, tmp_path, spec=DUMMY):
    return runner.run_train(conn=db, as_of=AS_OF, models=[spec], artefact_root=tmp_path)[spec.name]


def _daily(db, spec=DUMMY):
    return runner.run_daily(conn=db, as_of=AS_OF, models=[spec])[spec.name]


def _status(db, name="loc_dummy"):
    return db.execute("SELECT * FROM ml_model_status WHERE model = ?", (name,)).fetchone()


def _fixed(model, simple):
    """A train() that reports these scores."""
    def train(frames, out_dir):
        (out_dir / "mean.txt").write_text("0.5")
        return TrainResult({"mae": model}, {"mae": simple}, "mean.txt")
    return replace(DUMMY, train=train)


@pytest.mark.parametrize("spec", [*registry.MODELS, DUMMY], ids=lambda s: s.name)
def test_contract_every_model_runs_on_the_invented_trip(db, tmp_path, spec):
    assert spec.name.startswith("loc_")
    frames = spec.build(db, AS_OF)
    assert all("date" in f for n, f in frames.items() if not n.startswith("static_"))
    assert _train(db, tmp_path, spec) != "failed"
    assert _daily(db, spec) != "failed", _status(db, spec.name)["last_error"]


def test_train_predict_score_and_status(db, tmp_path):
    assert _train(db, tmp_path, _fixed(1.0, 2.0)) == "promoted"
    run = db.execute("SELECT * FROM ml_runs").fetchone()
    assert (run["status"], run["serving"], run["train_start"], run["train_end"]) == ("success", 1, "2030-01-01",
                                                                                   "2030-03-01")
    assert run["data_hash"] and run["artefact_sha256"] and run["scores_json"]
    outcome = _daily(db)
    status = _status(db)
    assert outcome in ("model", "simple")
    assert status["mode"] == "shadow" and status["last_error"] is None
    assert status["model_score"] is not None and status["simple_score"] is not None
    assert db.execute("SELECT COUNT(*) FROM ml_predictions WHERE actual IS NOT NULL").fetchone()[0] > 100


def test_the_toy_model_trains_for_real(db, tmp_path):
    assert _train(db, tmp_path) in ("promoted", "not promoted")
    assert db.execute("SELECT status FROM ml_runs").fetchone()[0] == "success"


def test_splits_never_look_ahead():
    days = [f"2030-01-{d:02d}" for d in range(1, 31)]
    splits = list(evaluate.walk_forward_splits(reversed(days), 14))
    assert [t for _, test in splits for t in test] == days[14:]
    for train, test in splits:
        assert max(train) < min(test)
    frames = {"d": pd.DataFrame({"date": days}), "static_x": pd.DataFrame({"a": [1]})}
    assert evaluate.cut(frames, splits[0][0])["d"]["date"].max() == "2030-01-14"
    assert len(evaluate.cut(frames, [])["static_x"]) == 1
    with pytest.raises(KeyError):
        evaluate.cut({"undated": pd.DataFrame({"a": [1]})}, days)


def test_promotion(db, tmp_path):
    assert _train(db, tmp_path, _fixed(3.0, 2.0)) == "not promoted"      # loses to the simple method
    assert _daily(db) == "simple"
    assert _train(db, tmp_path, _fixed(1.0, 2.0)) == "promoted"
    assert _train(db, tmp_path, _fixed(1.5, 1.8)) == "promoted"          # harder days: still beats simple on them
    assert _train(db, tmp_path, _fixed(1.5, 1.2)) == "not promoted"      # the serving one stays
    assert [r[0] for r in db.execute("SELECT serving FROM ml_runs ORDER BY id")] == [0, 0, 1, 0]
    assert _daily(db, replace(_fixed(1.0, 2.0), version=2)) == "simple"   # an old artefact never serves a new version


def _silent(model, simple):
    """A model that records no predictions, like the place clusters."""
    return replace(_fixed(model, simple), predict=lambda artefact, frames: [], simple=lambda frames: [])


def test_a_losing_retraining_stops_a_model_nothing_checks_live(db, tmp_path):
    assert _train(db, tmp_path, _silent(1.0, 2.0)) == "promoted"
    assert _daily(db, _silent(1.0, 2.0)) == "model"
    assert _train(db, tmp_path, _silent(2.5, 2.0)) == "not promoted"
    assert [r[0] for r in db.execute("SELECT serving FROM ml_runs ORDER BY id")] == [0, 0]
    for _ in range(2):                                       # the card keeps saying why after a daily run
        assert _daily(db, _silent(2.5, 2.0)) == "simple"
        status = _status(db)
        assert status["serving_run_id"] is None and status["reason"] == runner.LOST_REASON
        assert (status["model_score"], status["simple_score"]) == (2.5, 2.0)
    assert _train(db, tmp_path, _silent(1.0, 2.0)) == "promoted"
    assert _daily(db, _silent(1.0, 2.0)) == "model"


def test_fallback_needs_14_worse_days(db, tmp_path):
    score = DUMMY.score
    pairs = [(f"2030-01-{d:02d}", 5.0, 1.0, 1.0) for d in range(1, 15)]
    assert evaluate.fallback(pairs[:13], score, "mae", False)[0] is False
    assert evaluate.fallback(pairs, score, "mae", False) == (True, 4.0, 0.0)

    def bad(artefact, frames):
        return [{"ts_key": d, "value": 100.0} for d in frames["days"]["date"]]

    spec = replace(_fixed(1.0, 2.0), predict=bad)
    _train(db, tmp_path, spec)
    assert _daily(db, spec) == "model"                     # every date predicted was trained on, so none is scored
    db.execute("UPDATE ml_runs SET train_end = '2030-01-10'")
    assert _daily(db, spec) == "simple"
    assert _daily(db, replace(spec, version=2)) == "simple" and _status(db)["model_score"] is None   # not version 1's
    _daily(db, spec)
    status = _status(db)
    assert status["serving_run_id"] is None and status["reason"] == runner.FALLBACK_REASON


def test_predictions_are_written_once_unless_nothing_trains(db):
    rows = [{"ts_key": "2030-01-02", "value": 1.0}]
    later = [{"ts_key": "2030-01-02", "value": 9.0}]
    value = lambda: db.execute("SELECT value FROM ml_predictions").fetchone()[0]
    for spec, expected in ((DUMMY, 1.0), (replace(DUMMY, trains=False), 9.0)):
        db.execute("DELETE FROM ml_predictions")
        store.record_predictions(db, spec, None, rows, "simple")
        store.record_predictions(db, spec, None, later, "simple")
        assert value() == expected


def test_a_model_that_trains_nothing_records_each_run(db, tmp_path):
    spec = replace(DUMMY, trains=False, train=None, predict=lambda artefact, frames: dummy_model._simple(frames))
    assert _train(db, tmp_path, spec) == "nothing to train"
    assert _daily(db, spec) == "model"
    assert db.execute("SELECT status FROM ml_runs").fetchone()[0] == "success"


def test_one_failing_model_does_not_stop_the_others(db):
    def boom(conn, as_of):
        raise RuntimeError("broken on purpose")

    broken = replace(DUMMY, name="loc_broken", build=boom)
    assert runner.run_daily(conn=db, as_of=AS_OF, models=[broken, DUMMY]) == {"loc_broken": "failed",
                                                                            "loc_dummy": "simple"}
    assert "broken on purpose" in _status(db, "loc_broken")["last_error"]


@pytest.mark.parametrize("trains", [True, False])
def test_the_simple_method_serves_when_the_model_fails(db, tmp_path, trains):
    def boom(artefact, frames):
        raise ValueError("bad file")

    kept = []
    spec = replace(_fixed(1.0, 2.0), trains=trains, predict=boom, store=lambda conn, run_id, rows: kept.append((run_id, rows)))
    _train(db, tmp_path, spec)
    outcome = _daily(db, spec)
    assert outcome == runner.MODEL_FAILED and runner.failures({"loc_dummy": outcome, "x": "model"}) == ["loc_dummy"]
    status = _status(db)
    assert status["last_error"] == "ValueError: bad file" and status["reason"] == runner.ERROR_REASON
    assert status["serving_run_id"] is None and status["last_run_at"]
    assert kept[0][0] is None and kept[0][1]
    assert {r[0] for r in db.execute("SELECT source FROM ml_predictions")} == {"simple"}
    if not trains:
        assert db.execute("SELECT status FROM ml_runs").fetchone()[0] == "failed"


def test_a_missing_model_file_leaves_the_simple_method_serving(db, tmp_path):
    _train(db, tmp_path, _fixed(1.0, 2.0))
    db.execute("UPDATE ml_runs SET artefact_path = '/nowhere/mean.txt'")
    assert _daily(db) == runner.MODEL_FAILED


def test_the_day_to_predict_is_not_training_data():
    frames = {"days": pd.DataFrame({"date": ["2030-01-01", "2030-01-02"]}), "today": pd.DataFrame({"date": ["2030-01-03"]})}
    assert runner._frame_facts(frames)["train_end"] == "2030-01-02"


def test_switched_off_and_waiting(db):
    with patch.object(runner, "get_value", return_value="off"):
        assert _daily(db) == "off"
    db.execute("DELETE FROM location_overland")
    assert _daily(db) == "waiting"
    assert _status(db)["can_show"] == 0


def test_old_run_tables_gain_the_columns(tmp_path):
    from database.ml.correlations import ML_RUNS_ADDED, table as runs
    path = tmp_path / "old.db"
    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE ml_runs (id INTEGER PRIMARY KEY, model TEXT, version TEXT, status TEXT, "
                     "compute_host TEXT, started_at TEXT, finished_at TEXT, days_used INTEGER, features_used INTEGER, "
                     "params_json TEXT, notes TEXT, created_at TEXT)")
    with patch("database.connection.DB_FILE", path):
        runs.init()
        runs.init()
    with sqlite3.connect(path) as conn:
        assert {c for c, _ in ML_RUNS_ADDED} <= {r[1] for r in conn.execute("PRAGMA table_info(ml_runs)")}


def test_labels_survive_prune_and_reset():
    from database import admin, pruning
    assert {"ml_labels", "ml_predictions", "ml_model_status"} <= pruning.EXCLUDE_TABLES
    assert "ml_labels" in admin.RESET_EXCLUDE
