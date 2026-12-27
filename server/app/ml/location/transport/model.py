"""
ml/location/transport/model.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
How each journey was travelled. Pure: nothing from database, config or notifications.

Frames:
  journeys  one row per journey that is not a flight, oldest first: (date, COLUMNS). `label` is the owner's answer or a
            recorded workout's type (`from_workout` 1), or "". `recent` marks the rows whose guesses are recorded.

A gradient boosting classifier over the journey's features, then smoothing across journeys that follow each other (a
ride split by a short halt is one ride). A type is learned once it has CLASS_MIN examples: a rarer vehicle is folded into
`road`, and walking, running or cycling below that stays with the speed rules.

The simple method is the speed rules, with "road" read as the owner's commonest vehicle. The model is scored on the
owner's own answers only, walking forward a week of answered days at a time, and has to beat both readings of the rules.
"""
from __future__ import annotations

from collections import Counter

import numpy as np
import pandas as pd
from sklearn.ensemble import GradientBoostingClassifier
from sklearn.utils.class_weight import compute_sample_weight

from ml.core import evaluate, onnx
from ml.core.spec import MODEL_SOURCE, TrainResult
from ml.nn.hmm import viterbi

VERSION = 1                     # bump when features, code or method settings change
SELF_PROPELLED = ("walk", "run", "cycle")
VEHICLES = ("car", "bus", "train", "boat")
MODES = SELF_PROPELLED + VEHICLES      # flights come from the flight records, so they are never learned
ROAD = "road"
CLASS_MIN = 20                  # examples a type needs before it is learned on its own
LABELS_MIN = 100                # the owner's answers needed before anything is trained
CHAIN_GAP_MINS = 30             # journeys further apart than this do not inform each other
SWITCH_COST = 2.0               # what changing type costs between journeys that touch, falling to 0 at the gap above
TEST_DAYS = 7
ARTEFACT = "params.npz"
MOTIONS = ("driving", "walking", "running", "cycling", "stationary")
FEATURES = ("distance_m", "duration_mins", "mean_kph", "p90_kph", "top_kph", "speed_sd_kph", "stop_share",
            "straightness", "alt_change_m", "alt_range_m", "fixes_per_min", *(f"motion_{m}" for m in MOTIONS))
COLUMNS = ["date", "start_ts", "end_ts", "rule_mode", "label", "from_workout", "recent", *FEATURES]
TEXT_COLUMNS = ("start_ts", "end_ts", "rule_mode", "label")
PARAMS = {"class_min": CLASS_MIN, "labels_min": LABELS_MIN, "switch_cost": SWITCH_COST, "chain_gap_mins": CHAIN_GAP_MINS,
          "trees": 100, "depth": 2, "rate": 0.05}


def _text(frame: pd.DataFrame) -> pd.DataFrame:
    """The frame with empty strings where a CSV round trip left gaps."""
    return frame.assign(**{c: frame[c].fillna("").astype(str) for c in TEXT_COLUMNS}).reset_index(drop=True)


def matrix(rows: pd.DataFrame) -> np.ndarray:
    return rows[list(FEATURES)].astype(float).fillna(0.0).to_numpy(np.float32)


def learned_classes(labels) -> list[str]:
    """The types learned from these examples: each with CLASS_MIN of its own, and `road` for the rarer vehicles."""
    counts = Counter(labels)
    classes = [m for m in MODES if counts[m] >= CLASS_MIN]
    if any(counts[v] and v not in classes for v in VEHICLES):
        classes.append(ROAD)
    return classes


def target(label: str, classes) -> str | None:
    """What an example teaches under these classes, or None when it teaches nothing."""
    if label in classes:
        return label
    return ROAD if label in VEHICLES and ROAD in classes else None


def fit(rows: pd.DataFrame, classes) -> GradientBoostingClassifier | None:
    y = np.array([target(label, classes) or "" for label in rows["label"]], dtype=object)
    keep = y != ""
    if len(set(y[keep])) < 2:
        return None
    y = y[keep].astype(str)
    model = GradientBoostingClassifier(n_estimators=PARAMS["trees"], max_depth=PARAMS["depth"],
                                       learning_rate=PARAMS["rate"], random_state=0)
    return model.fit(matrix(rows[keep]), y, sample_weight=compute_sample_weight("balanced", y))


def _minutes(a: str, b: str) -> float:
    return (pd.Timestamp(b) - pd.Timestamp(a)).total_seconds() / 60


def decide(rows: pd.DataFrame, chances: np.ndarray, classes: list[str]) -> list[tuple[str, float | None, bool]]:
    """(type, confidence, whether the model said it) for each row, oldest first.

    A journey the rules call walk, run or cycle keeps that where the model never learned it. The rest are smoothed over
    each chain of journeys that follow closely with no walk between; an answered journey in a chain holds its answer."""
    classes = [str(c) for c in classes]
    out: list[tuple[str, float | None, bool]] = []
    chain: list[tuple[int, list[float], float]] = []
    previous_end = None

    def close():
        if chain:
            path = viterbi([s for _, s, _ in chain], [c for _, _, c in chain])
            for (i, _, _), state in zip(chain, path):
                if not rows.at[i, "label"]:
                    out[i] = (classes[state], round(float(chances[i, state]), 3), True)
            chain.clear()

    for i, (rule, label, start, end) in enumerate(zip(rows["rule_mode"], rows["label"], rows["start_ts"],
                                                      rows["end_ts"])):
        known = target(label, classes)
        covered = known is not None or rule not in SELF_PROPELLED or rule in classes
        if label:
            out.append((known or label, None, False))
        elif covered:
            best = int(chances[i].argmax())
            out.append((classes[best], round(float(chances[i, best]), 3), True))
        else:
            out.append((rule, None, False))
        gap = _minutes(previous_end, start) if previous_end else None
        previous_end = end
        if gap is not None and gap > CHAIN_GAP_MINS:
            close()
        if not covered or out[i][0] == "walk" or (label and known is None):
            close()
            continue
        if known is not None:
            scores = [0.0 if c == known else -20.0 for c in classes]
        else:
            scores = np.log(np.clip(chances[i], 1e-6, 1.0)).tolist()
        cost = SWITCH_COST * max(0.0, 1 - max(gap, 0) / CHAIN_GAP_MINS) if chain else 0.0
        chain.append((i, scores, cost))
    close()
    return out


def commonest_vehicle(rows: pd.DataFrame) -> str | None:
    counts = Counter(label for label, workout in zip(rows["label"], rows["from_workout"])
                     if label in VEHICLES and not workout)
    return max(VEHICLES, key=lambda v: counts[v]) if counts else None


def read_road(rule: str, vehicle: str | None) -> str:
    return vehicle if rule == ROAD and vehicle else rule


def f1_by_class(predicted, actual) -> dict[str, float]:
    out = {}
    for c in sorted(set(actual)):
        hit = sum(p == c == a for p, a in zip(predicted, actual))
        total = sum(p == c for p in predicted) + sum(a == c for a in actual)
        out[c] = 2 * hit / total if total else 0.0
    return out


def score(predicted, actual) -> dict:
    """The mean of the F1 of each type the owner actually used."""
    found = f1_by_class(predicted, actual)
    return {"mode_f1": float(np.mean(list(found.values()))) if found else float("nan")}


def _scores(predicted, actual) -> dict:
    out = score(predicted, actual)
    counts = Counter(actual)
    for c, value in f1_by_class(predicted, actual).items():
        out[f"f1_{c}"], out[f"n_{c}"] = value, counts[c]
    return out


def walk_forward(journeys: pd.DataFrame, classes: list[str]) -> tuple[list, list, list, list]:
    """(actual, model, rules, commonest) over the owner's answers, each week judged by what was known before it."""
    own = journeys[journeys["label"].isin(MODES) & (journeys["from_workout"] == 0)]
    actual, model, rules, commonest = [], [], [], []
    for train_days, test_days in evaluate.walk_forward_splits(
            own["date"], max(10, own["date"].nunique() // 3), TEST_DAYS):
        known = journeys["date"].isin(train_days)
        train_rows = journeys[known & (journeys["label"] != "")]
        fitted = fit(train_rows, classes)
        if fitted is None:
            continue
        hidden = journeys.assign(label=journeys["label"].where(known, ""))
        found = decide(hidden, fitted.predict_proba(matrix(hidden)), list(fitted.classes_))
        vehicle = commonest_vehicle(train_rows)
        for i in own.index[own["date"].isin(test_days)]:
            truth, rule = own.at[i, "label"], own.at[i, "rule_mode"]
            actual.append(target(truth, classes) or truth)
            model.append(found[i][0])
            rules.append(rule)
            commonest.append(target(read_road(rule, vehicle), classes) or read_road(rule, vehicle))
    return actual, model, rules, commonest


def train(frames, out_dir) -> TrainResult:
    """Score walking forward, then fit on every example. The ONNX file travels inside an .npz with its class names."""
    journeys = _text(frames["journeys"])
    examples = journeys[journeys["label"].isin(MODES)]
    classes = learned_classes(examples["label"])
    actual, predicted, rules, commonest = walk_forward(journeys, classes)
    fitted = fit(examples, classes)
    if fitted is None or not actual:
        raise ValueError("Not enough answered journeys to train the transport model")

    simple_scores = max(_scores(rules, actual), _scores(commonest, actual), key=lambda s: s["mode_f1"])
    simple_scores = {**simple_scores, "rules_f1": score(rules, actual)["mode_f1"],
                     "commonest_f1": score(commonest, actual)["mode_f1"]}

    path = out_dir / "transport.onnx"
    onnx.save(fitted, matrix(examples), path)
    np.savez(out_dir / ARTEFACT, onnx=np.frombuffer(path.read_bytes(), dtype=np.uint8),
             classes=np.array(fitted.classes_, dtype=str))
    path.unlink()
    workouts = int(examples["from_workout"].sum())
    return TrainResult(_scores(predicted, actual), simple_scores, ARTEFACT,
                       {**PARAMS, "classes": [str(c) for c in fitted.classes_], "answers": int(len(examples) - workouts),
                        "workouts": workouts, "scored": len(actual)},
                       days_used=int(examples["date"].nunique()), features_used=len(FEATURES))


def _rows(journeys: pd.DataFrame, found) -> list[dict]:
    out = []
    for row, (mode, confidence, by_model) in zip(journeys.to_dict("records"), found):
        if row["label"] and not row["from_workout"]:
            continue
        item = {"start_ts": row["start_ts"], "end_ts": row["end_ts"], "mode": mode, "confidence": confidence,
                "source": MODEL_SOURCE if by_model else "rule"}
        if row["recent"]:
            item.update(ts_key=row["start_ts"], key=row["end_ts"], value=mode)
        out.append(item)
    return out


def predict(artefact, frames) -> list[dict]:
    journeys = _text(frames["journeys"])
    if journeys.empty:
        return []
    with np.load(artefact, allow_pickle=False) as saved:
        session, classes = onnx.load(saved["onnx"].tobytes()), [str(c) for c in saved["classes"]]
    # A workout's type taught the model; it is not the owner's answer, so those journeys are guessed like any other.
    asked = journeys.assign(label=journeys["label"].where(journeys["from_workout"] == 0, ""))
    return _rows(journeys, decide(asked, onnx.predict(session, matrix(asked)), classes))


def simple(frames) -> list[dict]:
    journeys = _text(frames["journeys"])
    vehicle = commonest_vehicle(journeys)
    return _rows(journeys, [(read_road(rule, vehicle), None, False) for rule in journeys["rule_mode"]])
