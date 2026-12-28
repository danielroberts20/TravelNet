"""Day embeddings and day types (ml/location/embeddings/, ml/nn/autoencoder.py), on invented days."""
import json
from datetime import date, timedelta

import numpy as np
import pandas as pd
import pytest

from ml.location.embeddings import data, model
from ml.nn import autoencoder
from test_model_framework import db  # noqa: F401  (the invented database)

START = date(2030, 1, 1)


def _days(n=150, seed=3, start=0) -> pd.DataFrame:
    """Invented days of three kinds in turn: in, out walking, and a long drive. Some values are missing."""
    rng = np.random.default_rng(seed)
    rows = []
    for i in range(start, start + n):
        kind = i % 3
        row = {"date": (START + timedelta(days=i)).isoformat()}
        for name in model.NAMES:
            row[name] = float(rng.normal(5, 0.3))
        for h in model.HOURS:
            row[f"away_{h:02d}"] = float(kind > 0 and 9 <= h < 18)
        row.update(steps=(2000, 18000, 4000)[kind] + rng.normal(0, 300), driving_min=(0, 5, 300)[kind] + rng.normal(0, 3) ** 2,
                   max_km=(0.1, 3, 250)[kind] + abs(rng.normal(0, 0.2)), sleep_hours=(9, 7.5, 6)[kind] + rng.normal(0, 0.2))
        if rng.random() < 0.2:
            row["hrv_ms"] = np.nan
        rows.append(row)
    return pd.DataFrame(rows, columns=model.COLUMNS)


def _frames(days, previous=(), groups=()):
    return {"days": days,
            "static_previous": pd.DataFrame(list(previous), columns=model.PREVIOUS_COLUMNS).astype(
                {"group": float, "x": float, "y": float}),
            "static_groups": pd.DataFrame(list(groups), columns=["group"]).astype({"group": int})}


def test_the_loss_ignores_what_was_missing():
    values, rebuilt = np.array([[1.0, 2.0, 0.0]]), np.array([[1.0, 4.0, 99.0]])
    assert autoencoder.masked_loss(rebuilt, values, np.array([[True, True, False]])) == pytest.approx(2.0)
    assert autoencoder.masked_loss(rebuilt, values, np.zeros((1, 3), bool)) == 0


def test_gaps_are_marked_and_standardised_as_zero():
    x = np.array([[1.0, np.nan], [3.0, np.nan]])
    values, seen = model.scale(x, *model.fit_scale(x))
    assert values.tolist() == [[-1.0, 0.0], [1.0, 0.0]] and seen.tolist() == [[True, False], [True, False]]


def test_grouping_finds_steady_groups_of_a_fair_size():
    x = model.matrix(_days())
    values, seen = model.scale(x, *model.fit_scale(x))
    labels, sure, steady = model.grouping(model.fit_pca, model.fit_pca(values, seen)(values, seen)[0], values, seen)
    sizes = [int((labels == g).sum()) for g in set(labels.tolist()) - {-1}]
    assert len(sizes) >= 3 and min(sizes) >= model.MIN_GROUP and steady >= model.STEADY
    assert ((sure >= 0) & (sure <= 1)).all() and (sure[labels >= 0] >= model.CLEAR).all()


def test_a_day_between_groups_has_no_clear_group():
    rng = np.random.default_rng(1)
    code = np.vstack([rng.normal((0, 0), 0.3, (40, 2)), rng.normal((6, 0), 0.3, (40, 2)),
                      rng.normal((3, 5), 0.3, (40, 2)), [[3.0, 1.6]]])              # the last is between all three
    labels, sure = model.consensus(code, 3)
    assert len(set(labels[:120].tolist())) == 3 and (labels[:120] >= 0).all()
    assert labels[-1] == -1 and sure[-1] < model.CLEAR


def test_too_few_days_make_no_groups():
    values, seen = np.zeros((20, 4)), np.ones((20, 4), bool)
    assert model.grouping(model.fit_pca, np.zeros((20, 4)), values, seen)[0].tolist() == [-1] * 20


def test_the_autoencoder_is_kept_only_when_better_on_both():
    pca = {"rebuild_error": 0.5, "steadiness": 0.6}
    assert model.choose({"rebuild_error": 0.4, "steadiness": 0.7}, pca) == model.AUTOENCODER
    assert model.choose({"rebuild_error": 0.4, "steadiness": 0.5}, pca) == model.PCA
    assert model.choose({"rebuild_error": 0.6, "steadiness": 0.9}, pca) == model.PCA
    assert model.choose({}, pca) == model.PCA


def test_a_group_keeps_its_number_and_a_new_one_gets_an_unused_one():
    dates = [f"d{i}" for i in range(9)]
    previous = {**{d: 4 for d in dates[:3]}, **{d: 2 for d in dates[3:6]}}
    labels = np.array([0, 0, 0, 1, 1, 1, 2, 2, -1])
    assert model.renumber(labels, dates, previous, {2, 4, 7}).tolist() == [4, 4, 4, 2, 2, 2, 8, 8, -1]


def test_train_then_predict_groups_every_day_and_finds_a_similar_one(tmp_path):
    days = _days()
    result = model.train(_frames(days), tmp_path)
    assert result.artefact == "embeddings.npz" and result.days_used == 150
    assert result.simple_scores["rebuild_error"] > 0
    rows = model.predict(tmp_path / result.artefact, _frames(pd.concat([days, _days(n=2, seed=9, start=150)])))
    groups, out = rows[0]["groups"], rows[1:]
    assert len(out) == 152 and len(groups) >= 2 and all(g["stands_out"] for g in groups)
    assert all(r["similar"] and r["similar"] != r["date"] for r in out)
    assert any(r["matches"] for r in out)
    new, like = out[150], {r["date"]: r for r in out}
    assert new["group"] == like[new["similar"]]["group"] and new["group"] >= 0
    assert new["sure"] is None and out[0]["sure"] >= model.CLEAR
    json.dumps(rows)                                           # nothing numpy left in the rows


def test_a_retrain_keeps_group_numbers(tmp_path):
    days = _days()
    model.train(_frames(days), tmp_path)
    first = model.predict(tmp_path / "embeddings.npz", _frames(days))[1:]
    previous = [(r["date"], r["group"] + 10 if r["group"] >= 0 else np.nan, r["x"], r["y"]) for r in first]
    model.train(_frames(days, previous, [g + 10 for g in {r["group"] for r in first} if g >= 0]), tmp_path)
    again = model.predict(tmp_path / "embeddings.npz", _frames(days))[1:]
    assert {r["group"] for r in again if r["group"] >= 0} == {r["group"] + 10 for r in first if r["group"] >= 0}


def test_the_autoencoder_matches_its_onnx_file(tmp_path):
    pytest.importorskip("torch")
    from ml.core import onnx
    x = model.matrix(_days(60))
    values, seen = model.scale(x, *model.fit_scale(x))
    net = autoencoder.fit(values, seen, 4, epochs=200)
    code, rebuilt = autoencoder.run(net, values, seen)
    assert autoencoder.masked_loss(rebuilt, values, seen) < autoencoder.masked_loss(0 * values, values, seen)
    session = onnx.load(autoencoder.to_onnx(net))
    onnx.verify(session, np.hstack([values, seen])[:7], code[:7])


def test_store_writes_days_and_groups_and_keeps_retired_numbers(db):
    rows = [{"groups": [{"group": 0, "n_days": 1, "missing_share": 0.1, "stands_out": []}]},
            {"date": "2030-01-01", "code": [0.1], "x": 1.0, "y": 2.0, "group": 0, "error": 0.2,
             "sure": 0.9, "similar": "2030-01-02", "matches": []},
            {"date": "2030-01-02", "code": [0.2], "x": 1.0, "y": 2.0, "group": -1, "error": 0.3, "similar": None,
             "sure": None, "matches": []}]
    data.store(db, 5, rows)
    data.store(db, 6, [{"groups": []}, *rows[1:]])
    data.store(db, None, [])                                   # the simple method changes nothing
    stored = db.execute("SELECT date, cluster_label, model_version FROM ml_day_embeddings ORDER BY date").fetchall()
    assert [tuple(r) for r in stored] == [("2030-01-01", "0", "run-6"), ("2030-01-02", None, "run-6")]
    assert tuple(db.execute("SELECT group_id, active, n_days FROM ml_day_groups").fetchone()) == (0, 0, 0)
    assert data.build(db, __import__("datetime").datetime(2030, 2, 1, tzinfo=__import__("datetime").timezone.utc)
                      )["static_previous"]["group"].tolist()[0] == 0


def test_the_autoencoder_file_predicts_on_the_pi(tmp_path, monkeypatch):
    pytest.importorskip("torch")
    monkeypatch.setattr(model, "choose", lambda *a: model.AUTOENCODER)
    days = _days()
    model.train(_frames(days), tmp_path)
    out = model.predict(tmp_path / "embeddings.npz", _frames(days))[1:]
    assert len(out) == 150 and len(out[0]["code"]) == model.CODE_SIZE and all(np.isfinite(r["error"]) for r in out)


def _fill(conn, n=150):
    """The invented days as the feature layer and the daily summary would hold them."""
    for i, r in enumerate(_days(n).to_dict("records")):
        away = sum(r[f"away_{h:02d}"] for h in model.HOURS)
        conn.execute("INSERT INTO ml_day_facts (date, base_lat, base_lon, was_in_transit, hours_base, hours_known, "
                     "hours_other, places_visited, first_time_places, max_km_from_base, distance_km, minutes_walking, "
                     "minutes_driving, country_code, feature_version) VALUES (?, 1, 1, 0, ?, ?, 0, 1, 0, ?, 3, 30, ?, 'aa', 2)",
                     (r["date"], 24 - away, away, r["max_km"], r["driving_min"]))
        conn.executemany("INSERT INTO ml_hour_facts (hour_utc, local_date, local_hour, tz, state, coverage, "
                         "feature_version) VALUES (?, ?, ?, 'UTC', ?, 1, 2)",
                         [(f"{r['date']}T{h:02d}:00:00Z", r["date"], h, "other" if r[f"away_{h:02d}"] else "base")
                          for h in model.HOURS])
        conn.execute("INSERT INTO daily_summary (date, utc_start, utc_end, steps, sleep_hours, health_complete, "
                     "spend_complete) VALUES (?, ?, ?, ?, ?, 1, ?)",
                     (r["date"], f"{r['date']}T00:00:00Z", f"{r['date']}T23:59:59Z", r["steps"], r["sleep_hours"], i % 9 != 0))
    conn.commit()


def test_trained_on_the_pc_then_run_nightly(db, tmp_path):
    pytest.importorskip("skl2onnx")
    from datetime import datetime, timezone
    from unittest.mock import patch

    from compute import pc_job
    from compute.pc_job import PcShell
    from fake_pc import FakePc
    from ml.core import pc_train, runner
    from ml.location.embeddings.spec import SPEC

    _fill(db)
    pc, as_of = FakePc(tmp_path / "pc"), datetime(2030, 6, 30, tzinfo=timezone.utc)
    with patch.object(pc_job, "LOCK_FILE", tmp_path / "lock"), PcShell(pc.connect) as shell:
        outcome = runner.run_train(conn=db, models=[SPEC], artefact_root=tmp_path / "models", as_of=as_of,
                                   trainer=pc_train.PcTrainer(shell))[SPEC.name]
    run = db.execute("SELECT * FROM ml_runs ORDER BY id DESC").fetchone()
    assert outcome in ("promoted", "not promoted") and run["serving"] == 1, run["notes"]
    assert "--gpus all" in (pc.home / "docker.log").read_text()
    for _ in range(2):                                         # the second night starts from the first one's map
        assert runner.run_daily(conn=db, models=[SPEC], as_of=as_of)[SPEC.name] == "model"
    assert db.execute("SELECT COUNT(*) FROM ml_day_embeddings").fetchone()[0] == 150
    assert db.execute("SELECT COUNT(*) FROM ml_day_groups WHERE active = 1").fetchone()[0] >= 2
    assert db.execute("SELECT COUNT(*) FROM ml_predictions").fetchone()[0] == 0
    days = data.build(db, as_of)["days"].set_index("date")
    assert np.isnan(days.loc["2030-01-01", "spend"]) and days.loc["2030-01-02", "spend"] == 0
    assert days.loc["2030-01-01", "workout_load"] == 0
