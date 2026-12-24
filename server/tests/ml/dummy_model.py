"""A toy model for the framework tests: how far the day's GPS moved. The model is the training mean, the simple
method is yesterday's value."""
from __future__ import annotations

import pandas as pd

from ml.core import evaluate
from ml.core.spec import Gate, ModelSpec, TrainResult

MIN_DAYS = 14


def _gate(conn):
    n = conn.execute("SELECT COUNT(DISTINCT substr(timestamp, 1, 10)) FROM location_overland").fetchone()[0]
    ready = n >= MIN_DAYS
    return Gate(ready, ready, "Ready." if ready else f"Needs {MIN_DAYS} days of GPS.")


def _build(conn, as_of):
    gps = pd.read_sql_query("SELECT substr(timestamp, 1, 10) AS date, latitude, longitude FROM location_overland "
                            "ORDER BY timestamp", conn)
    step = gps.groupby("date")[["latitude", "longitude"]].diff().abs().sum(axis=1)
    return {"days": step.groupby(gps["date"]).sum().rename("moved").reset_index()}


def _mae(predicted, actual):
    return {"mae": sum(abs(p - a) for p, a in zip(predicted, actual)) / len(actual)}


def _rows(days, values):
    return [{"ts_key": d, "value": float(v)} for d, v in zip(days, values) if pd.notna(v)]


def _simple(frames):
    d = frames["days"]
    return _rows(d["date"], d["moved"].shift(1))


def _predict(artefact, frames):
    d = frames["days"]
    return _rows(d["date"], [float(artefact.read_text())] * len(d))


def _train(frames, out_dir):
    d = frames["days"]
    model, simple, actual = [], [], []
    previous = d["moved"].shift(1)
    for train_dates, test_dates in evaluate.walk_forward_splits(d["date"], MIN_DAYS):
        mean = evaluate.cut(frames, train_dates)["days"]["moved"].mean()
        test = d["date"].isin(test_dates)
        model += [mean] * int(test.sum())
        simple += list(previous[test])
        actual += list(d["moved"][test])
    (out_dir / "mean.txt").write_text(str(d["moved"].mean()))
    return TrainResult(_mae(model, actual), _mae(simple, actual), "mean.txt", days_used=len(d), features_used=1)


def _actuals(conn, pending):
    moved = dict(_build(conn, None)["days"].itertuples(index=False, name=None))
    return {r["id"]: (moved[r["ts_key"]], None) for r in pending if r["ts_key"] in moved}


SPEC = ModelSpec(name="loc_dummy", version=1, trains=True, metric="mae", higher_is_better=False, gate=_gate,
                 build=_build, train=_train, predict=_predict, simple=_simple, score=_mae,
                 store=lambda conn, run_id, rows: None, actuals=_actuals)
