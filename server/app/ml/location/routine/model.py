"""
ml/location/routine/model.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The routine model: for each waking hour of a day, the chance of being away from base, from earlier days only. Pure:
nothing from database, config or notifications.

Frames:
  hours  (date, hour, away) every waking hour of the days before today; away is 1, 0 or missing (under half covered)
  days   (date, nights_at_base, phase) the same days; phase is the reading that did not look ahead
  today  (date) the day to predict

The simple method is the share of the last SIMPLE_DAYS days this hour was spent away, smoothed by half an observation
each way so that it never says 0% or 100%. It also serves, row by row, on any day that does not follow a settled one or
falls in the first MIN_NIGHTS nights at a base.
"""
from __future__ import annotations

import math
from datetime import date, timedelta

import numpy as np
import pandas as pd

from ml.core import evaluate, onnx
from ml.core.spec import TrainResult

VERSION = 1                     # bump when features, code or method settings change
WAKING = tuple(range(7, 23))
SIMPLE_DAYS = 14
MIN_NIGHTS = 14
MIN_TRAIN_DAYS = 60
TEST_DAYS = 7
MISSING = -1.0                  # every feature is 0 or more, so this is a value of its own to a tree
CLIP = 1e-3
PHASES = {"settled": 0, "moving": 1, "transit": 2}
PARAMS = {"max_depth": 3, "learning_rate": 0.03, "max_iter": 150, "min_samples_leaf": 80, "l2_regularization": 1.0}
FEATURES = ["hour", "weekday", "weekend", "away_1d", "away_7d", "away_14d", "share_hour_7d", "share_hour_28d",
            "share_weekday_4w", "share_yesterday", "share_3d", "nights_at_base", "phase"]


def _shift(day: str, n: int) -> str:
    return (date.fromisoformat(day) + timedelta(days=n)).isoformat()


def _known(value) -> bool:
    return value is not None and not (isinstance(value, float) and math.isnan(value))


def _mean(values) -> float:
    found = [v for v in values if _known(v)]
    return sum(found) / len(found) if found else MISSING


def features(hours: pd.DataFrame, days: pd.DataFrame, dates) -> pd.DataFrame:
    """One row per waking hour of each date: FEATURES, `simple`, `fallback` and `away` (the target, missing when not
    known). Everything but `away` comes from days before the row's own."""
    away: dict[tuple[str, int], float] = {}
    for day, hour, value in zip(hours["date"], hours["hour"], hours["away"]):
        if _known(value):
            key = (str(day), int(hour))
            away[key] = max(away.get(key, 0.0), float(value))     # a repeated clock hour: away if either was
    facts = {str(d): (n, p) for d, n, p in zip(days["date"], days["nights_at_base"], days["phase"])}

    rows = []
    for day in dates:
        day = str(day)
        before = _shift(day, -1)
        nights, phase = facts.get(before, (None, None))
        nights = float(nights) if _known(nights) else None
        yesterday = _mean(away.get((before, h)) for h in WAKING)
        recent = _mean(away.get((_shift(day, -k), h)) for k in (1, 2, 3) for h in WAKING)
        weekday = date.fromisoformat(day).weekday()
        for hour in WAKING:
            lag = [away.get((_shift(day, -k), hour)) for k in range(1, 29)]
            last = [v for v in lag[:SIMPLE_DAYS] if v is not None]
            rows.append({
                "date": day, "hour": hour, "weekday": weekday, "weekend": int(weekday >= 5),
                "away_1d": MISSING if lag[0] is None else lag[0],
                "away_7d": MISSING if lag[6] is None else lag[6],
                "away_14d": MISSING if lag[13] is None else lag[13],
                "share_hour_7d": _mean(lag[:7]), "share_hour_28d": _mean(lag),
                "share_weekday_4w": _mean(lag[6::7]), "share_yesterday": yesterday, "share_3d": recent,
                "nights_at_base": MISSING if nights is None else nights,
                "phase": PHASES.get(phase, MISSING),
                "simple": (sum(last) + 0.5) / (len(last) + 1),
                "fallback": phase != "settled" or nights is None or nights < MIN_NIGHTS,
                "away": away.get((day, hour), np.nan)})
    return pd.DataFrame(rows, columns=["date", *FEATURES, "simple", "fallback", "away"])


def _served(chance, table: pd.DataFrame) -> np.ndarray:
    return np.where(table["fallback"].to_numpy(bool), table["simple"].to_numpy(float),
                    np.clip(np.asarray(chance, dtype=float), CLIP, 1 - CLIP))


def _rows(table: pd.DataFrame, values) -> list[dict]:
    return [{"ts_key": f"{d}T{int(h):02d}", "value": float(v)} for d, h, v in zip(table["date"], table["hour"], values)]


def _today(frames) -> pd.DataFrame:
    return features(frames["hours"], frames["days"], list(frames["today"]["date"]))


def predict(artefact, frames) -> list[dict]:
    table = _today(frames)
    chance = onnx.predict(artefact, table[FEATURES].to_numpy(np.float32))[:, 1]
    return _rows(table, _served(chance, table))


def simple(frames) -> list[dict]:
    """The hour rows, and one `day` row a day that the day's surprise is filled into afterwards."""
    table = _today(frames)
    return _rows(table, table["simple"]) + [{"ts_key": str(d), "key": "day"} for d in frames["today"]["date"]]


def score(predicted, actual) -> dict:
    p = np.clip(np.asarray(predicted, dtype=float), 1e-6, 1 - 1e-6)
    a = np.asarray(actual, dtype=float)
    return {"log_loss": float(-np.mean(a * np.log(p) + (1 - a) * np.log(1 - p)))}


def _fit(table: pd.DataFrame):
    from sklearn.ensemble import HistGradientBoostingClassifier
    model = HistGradientBoostingClassifier(random_state=0, early_stopping=False, **PARAMS)
    return model.fit(table[FEATURES].to_numpy(np.float32), table["away"].to_numpy(int))


def train(frames, out_dir) -> TrainResult:
    """Walk forward a week at a time, scoring what would have been served, then fit the file on every day."""
    hours, days = frames["hours"], frames["days"]
    table = features(hours, days, sorted({str(d) for d in hours["date"]}))
    known = table[table["away"].notna()]
    model_p, simple_p, actual = [], [], []
    for past_days, test_days in evaluate.walk_forward_splits(known["date"], MIN_TRAIN_DAYS, TEST_DAYS):
        past, test = known[known["date"].isin(past_days)], known[known["date"].isin(test_days)]
        if past["away"].nunique() < 2:
            continue
        chance = _fit(past).predict_proba(test[FEATURES].to_numpy(np.float32))[:, 1]
        model_p += list(_served(chance, test))
        simple_p += list(test["simple"])
        actual += list(test["away"])
    if not actual:
        raise ValueError("Not enough days with both outcomes to test the routine model")
    onnx.save(_fit(known), known[FEATURES].to_numpy(np.float32)[-500:], out_dir / "model.onnx")
    return TrainResult(score(model_p, actual), score(simple_p, actual), "model.onnx", dict(PARAMS),
                       days_used=int(known["date"].nunique()), features_used=len(FEATURES))
