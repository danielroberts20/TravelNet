"""Made-up days whose outcome depends on two inputs, and a small gradient boosting classifier that learns it."""
from __future__ import annotations

import numpy as np
import pandas as pd

from ml.core import evaluate, onnx
from ml.core.spec import TrainResult

FEATURES = ["a", "b"]
DAYS, PER_DAY, MIN_DAYS = 120, 10, 90


def frames() -> dict:
    rng = np.random.default_rng(3)
    days = pd.DataFrame({"date": np.repeat(pd.date_range("2030-01-01", periods=DAYS).strftime("%Y-%m-%d"), PER_DAY),
                         "a": rng.normal(size=DAYS * PER_DAY), "b": rng.normal(size=DAYS * PER_DAY)})
    days["y"] = (days["a"] * days["b"] > 0).astype(int)
    return {"days": days}


def brier(predicted, actual) -> dict:
    return {"brier": float(np.mean((np.asarray(predicted) - np.asarray(actual)) ** 2))}


def predict(artefact, frames) -> list[dict]:
    d = frames["days"]
    chance = onnx.predict(artefact, d[FEATURES])[:, 1]
    return [{"ts_key": day, "key": str(i), "value": float(p)} for i, (day, p) in enumerate(zip(d["date"], chance))]


def simple(frames) -> list[dict]:
    d = frames["days"]
    return [{"ts_key": day, "key": str(i), "value": float(d["y"].mean())} for i, day in enumerate(d["date"])]


def train(frames, out_dir) -> TrainResult:
    from sklearn.ensemble import HistGradientBoostingClassifier
    d = frames["days"]
    params = {"max_iter": 60, "learning_rate": 0.2}
    model_p, simple_p, actual = [], [], []
    for train_dates, test_dates in evaluate.walk_forward_splits(d["date"], MIN_DAYS):
        past, test = d[d["date"].isin(train_dates)], d[d["date"].isin(test_dates)]
        fitted = HistGradientBoostingClassifier(random_state=0, **params).fit(past[FEATURES].to_numpy(), past["y"])
        model_p += list(fitted.predict_proba(test[FEATURES].to_numpy())[:, 1])
        simple_p += [past["y"].mean()] * len(test)
        actual += list(test["y"])
    onnx.save(fitted, test[FEATURES], out_dir / "model.onnx")          # the last fold's model, on rows it never saw
    return TrainResult(brier(model_p, actual), brier(simple_p, actual), "model.onnx", params, days_used=DAYS,
                       features_used=len(FEATURES))
