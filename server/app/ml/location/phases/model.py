"""
ml/location/phases/model.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~
Types of day learned from the daily measures, and the stretches they make. Pure: nothing from database, config or
notifications.

Frames:
  days           one row per day, oldest first: (date, transit, rule, confirmed, stretch, FEATURES). `rule` is the trip
                 phase rule's past-only phase, `confirmed` the phase of a stretch the owner confirmed (or ""), `stretch`
                 that stretch's first date.
  static_states  the states known already: (state, phase, FEATURES as averages). A retrain keeps their numbers, and
                 `phase` carries the owner's say on whether such days are settled or moving.

A hidden Markov model with Gaussian outputs and a strong stay-put prior; 2 to 6 states, the lowest BIC among those that
come out the same from different starts. Two readings are kept apart: `past` uses only the days up to each day, `full`
uses every day and is for looking back. Transit days tell the model nothing and get no state.

The simple method is the rule's past-only reading. Both are judged on confirmed stretches: the share of days of each
phase read correctly, and how many days pass before a stretch is spotted.
"""
from __future__ import annotations

import json
from itertools import combinations

import numpy as np
import pandas as pd

from ml.core import evaluate
from ml.core.spec import TrainResult
from ml.nn.hmm import emission_log, fit_gaussian, forward, smooth

VERSION = 2                     # bump when features, code or method settings change
FEATURES = ("hours_away", "max_km", "base_changed", "places", "first_places", "novelty", "spend", "sleep", "mood")
LOGGED = ("max_km", "places", "first_places")        # long tails
COLUMNS = ["date", "transit", "rule", "confirmed", "stretch", *FEATURES]
STATE_COLUMNS = ["state", "phase", *FEATURES]
STATES = range(2, 7)
SEEDS = 4
STAY = 20.0                     # pseudo-days of staying put
STABLE = 0.75                   # adjusted Rand index between starts
MOVING_SHARE = 0.2              # a state whose base changes on this share of days counts as moving
SAME_STATE = 1.5                # furthest (standard deviations, root mean square) a state can drift and keep its number
MIN_STRETCH = 3
MIN_TRAIN_DAYS = 60
TEST_DAYS = 7
ARTEFACT = "hmm.npz"
PARAMS = {"states": [STATES.start, STATES.stop - 1], "stay": STAY, "stable": STABLE, "moving_share": MOVING_SHARE}


def _text(frame: pd.DataFrame) -> pd.DataFrame:
    return frame.assign(**{c: frame[c].fillna("").astype(str) for c in ("date", "rule", "confirmed", "stretch")}
                        ).reset_index(drop=True)


def raw(days: pd.DataFrame) -> np.ndarray:
    """The measures as they were, a transit day all missing."""
    x = days[list(FEATURES)].astype(float).to_numpy().copy()
    x[days["transit"].astype(int).to_numpy() == 1] = np.nan
    return x


def _logged(x: np.ndarray) -> np.ndarray:
    out = x.copy()
    for name in LOGGED:
        i = FEATURES.index(name)
        out[:, i] = np.log1p(out[:, i])
    return out


def scale(x: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    values = _logged(x)
    mean, std = np.zeros(x.shape[1]), np.ones(x.shape[1])
    for i in range(x.shape[1]):
        col = values[~np.isnan(values[:, i]), i]
        if len(col):
            mean[i] = col.mean()
            std[i] = col.std() if col.std() > 1e-6 else 1.0
    return mean, std


def standard(x: np.ndarray, mean: np.ndarray, std: np.ndarray) -> np.ndarray:
    return (_logged(x) - mean) / std


def agreement(a, b) -> float:
    """Adjusted Rand index of two groupings of the same days: 1 when they are the same whatever the numbers."""
    a, b = np.asarray(a), np.asarray(b)
    table = np.array([[np.sum((a == i) & (b == j)) for j in np.unique(b)] for i in np.unique(a)], dtype=float)

    def pairs(v):
        return (v * (v - 1) / 2).sum()

    together, rows, cols = pairs(table), pairs(table.sum(axis=1)), pairs(table.sum(axis=0))
    chance = rows * cols / max(len(a) * (len(a) - 1) / 2, 1)
    top = (rows + cols) / 2
    return 1.0 if top == chance else float((together - chance) / (top - chance))


def _path(fitted: dict, z: np.ndarray) -> np.ndarray:
    logb = emission_log(z, fitted["means"], fitted["var"])
    return smooth(logb, fitted["start"], fitted["trans"])[0].argmax(axis=1)


def select(z: np.ndarray) -> dict:
    """The fit with the lowest BIC among the numbers of states that come out the same from different starts."""
    days, found = int((~np.isnan(z)).any(axis=1).sum()), []
    for k in STATES:
        fits = [fit_gaussian(z, k, STAY, seed) for seed in range(SEEDS)]
        best = max(fits, key=lambda f: f["loglik"])
        path = _path(best, z)
        stable = float(np.mean([agreement(path, _path(f, z)) for f in fits if f is not best]))
        free = (k - 1) + k * (k - 1) + 2 * k * z.shape[1]
        found.append({**best, "k": k, "stability": stable, "bic": free * np.log(days) - 2 * best["loglik"]})
    steady = [f for f in found if f["stability"] >= STABLE]
    return min(steady, key=lambda f: f["bic"]) if steady else found[0]


def averages(x: np.ndarray, path: np.ndarray, k: int) -> np.ndarray:
    """states x measures: the plain averages of each state's days, NaN where a measure was never seen."""
    out = np.full((k, x.shape[1]), np.nan)
    for s in range(k):
        for i in range(x.shape[1]):
            col = x[path == s, i]
            col = col[~np.isnan(col)]
            if len(col):
                out[s, i] = col.mean()
    return out


def default_phase(mean) -> str:
    share = mean[FEATURES.index("base_changed")]
    return "moving" if share == share and share >= MOVING_SHARE else "settled"


def names(means: np.ndarray) -> list[str]:
    """A name for each state from its averages, all different."""
    away, far = FEATURES.index("hours_away"), FEATURES.index("max_km")
    out = [""] * len(means)
    for phase, column, words in (("settled", away, ("Close to base", "Usual days", "Out and about")),
                                 ("moving", far, ("On the road, short hops", "On the road", "On the road, long hauls"))):
        group = sorted((s for s in range(len(means)) if default_phase(means[s]) == phase),
                       key=lambda s: np.nan_to_num(means[s, column]))
        for rank, s in enumerate(group):
            if len(group) == 1:
                out[s] = "Based in one place" if phase == "settled" else "On the road"
            else:
                out[s] = words[0] if rank == 0 else words[2] if rank == len(group) - 1 else words[1]
    seen: dict[str, int] = {}
    for s, name in enumerate(out):
        seen[name] = seen.get(name, 0) + 1
        if seen[name] > 1:
            out[s] = f"{name} {seen[name]}"
    return out


def match(old: pd.DataFrame, means: np.ndarray, mean: np.ndarray, std: np.ndarray) -> list[int]:
    """A number for each new state: the known state it is closest to, one each, or the next unused number."""
    ids = [None] * len(means)
    if len(old):
        known = standard(old[list(FEATURES)].astype(float).to_numpy(), mean, std)
        new = standard(means, mean, std)
        gaps = []
        for i, a in enumerate(known):
            for j, b in enumerate(new):
                both = ~np.isnan(a) & ~np.isnan(b)
                if both.any():
                    gaps.append((float(np.sqrt(np.mean((a[both] - b[both]) ** 2))), i, j))
        used = set()
        for gap, i, j in sorted(gaps):
            if gap <= SAME_STATE and i not in used and ids[j] is None:
                ids[j] = int(old["state"].iloc[i])
                used.add(i)
    free = int(old["state"].max()) + 1 if len(old) else 1
    for j in range(len(ids)):
        if ids[j] is None:
            ids[j], free = free, free + 1
    return ids


def balanced(predicted, actual) -> float:
    """The mean, over the phases the owner confirmed, of the share of their days read correctly."""
    shares = [np.mean([p == a for p, a in zip(predicted, actual) if a == phase]) for phase in sorted(set(actual))]
    return float(np.mean(shares)) if shares else float("nan")


def score(predicted, actual) -> dict:
    return {"phase_agreement": balanced(predicted, actual)}


def delays(days: pd.DataFrame, read: dict) -> dict:
    """For each confirmed stretch that starts on a judged day: the days until ``read`` (date -> phase) first names its
    phase. A stretch never named counts its whole judged length."""
    waits, missed = [], 0
    for _, part in days[days["confirmed"] != ""].groupby(["stretch", "confirmed"]):
        judged = [(d, p) for d, p in zip(part["date"], part["confirmed"]) if d in read]
        if not judged or judged[0][0] != part["date"].iloc[0]:
            continue
        hit = next((n for n, (d, p) in enumerate(judged) if read[d] == p), None)
        missed += hit is None
        waits.append(len(judged) if hit is None else hit)
    return {"delay_days": float(np.mean(waits)) if waits else float("nan"), "stretches": len(waits), "missed": missed}


def walk_forward(days: pd.DataFrame, x: np.ndarray) -> tuple[dict, dict]:
    """(model, rule): date -> past-only phase for days judged by a fit that had only the days before them."""
    model, rule = {}, {}
    for train_dates, test_dates in evaluate.walk_forward_splits(days["date"], MIN_TRAIN_DAYS, TEST_DAYS):
        n, end = len(train_dates), len(train_dates) + len(test_dates)
        mean, std = scale(x[:n])
        z = standard(x[:end], mean, std)
        fitted = select(z[:n])
        phases = [default_phase(m) for m in averages(x[:n], _path(fitted, z[:n]), fitted["k"])]
        now = forward(emission_log(z, fitted["means"], fitted["var"]), fitted["start"], fitted["trans"])[0].argmax(axis=1)
        for i in range(n, end):
            if not int(days["transit"].iloc[i]):
                model[days["date"].iloc[i]] = phases[now[i]]
                rule[days["date"].iloc[i]] = days["rule"].iloc[i]
    return model, rule


def _scores(days: pd.DataFrame, read: dict) -> dict:
    judged = [(read[d], c) for d, c in zip(days["date"], days["confirmed"]) if c and d in read]
    return {**score([p for p, _ in judged], [c for _, c in judged]), "days": len(judged), **delays(days, read)}


def train(frames, out_dir) -> TrainResult:
    """Score walking forward, then fit on every day and give the states the numbers they had."""
    days, known = _text(frames["days"]), frames["static_states"]
    x = raw(days)
    if len(days) < MIN_TRAIN_DAYS:
        raise ValueError("Not enough days to train the trip phase model")
    model, rule = walk_forward(days, x)
    mean, std = scale(x)
    z = standard(x, mean, std)
    fitted = select(z)
    path = _path(fitted, z)
    means = averages(x, path, fitted["k"])
    ids = match(known, means, mean, std)
    np.savez(out_dir / ARTEFACT, start=fitted["start"], trans=fitted["trans"], means=fitted["means"],
             var=fitted["var"], mean=mean, std=std, ids=np.array(ids), averages=means,
             names=np.array(names(means), dtype=str))
    return TrainResult(_scores(days, model), _scores(days, rule), ARTEFACT,
                       {**PARAMS, "k": fitted["k"], "stability": round(fitted["stability"], 3),
                        "bic": round(float(fitted["bic"]), 1)},
                       days_used=int((~np.isnan(z)).any(axis=1).sum()), features_used=len(FEATURES))


def predict(artefact, frames) -> list[dict]:
    """The states first (a row with no ts_key), then one row for each day that is not in transit."""
    days, known = _text(frames["days"]), frames["static_states"]
    with np.load(artefact, allow_pickle=False) as saved:
        start, trans, means, var = saved["start"], saved["trans"], saved["means"], saved["var"]
        mean, std, ids = saved["mean"], saved["std"], [int(i) for i in saved["ids"]]
        means_raw, proposed = saved["averages"], [str(n) for n in saved["names"]]
    if days.empty:
        return []
    said = {int(s): str(p) for s, p in zip(known["state"], known["phase"]) if str(p) in ("settled", "moving")}
    defaults = [default_phase(m) for m in means_raw]
    logb = emission_log(standard(raw(days), mean, std), means, var)
    past = forward(logb, start, trans)[0].argmax(axis=1)
    full = smooth(logb, start, trans)[0].argmax(axis=1)
    states = [{"state": ids[s], "proposed": proposed[s], "default_phase": defaults[s],
               "averages": {f: None if np.isnan(v) else round(float(v), 4) for f, v in zip(FEATURES, means_raw[s])}}
              for s in range(len(ids))]
    rows = [{"states": states}]
    for i, (date, transit) in enumerate(zip(days["date"], days["transit"])):
        if not int(transit):
            rows.append({"ts_key": date, "value": said.get(ids[past[i]], defaults[past[i]]),
                         "past_state": ids[past[i]], "full_state": ids[full[i]]})
    return rows


def simple(frames) -> list[dict]:
    days = _text(frames["days"])
    return [{"ts_key": d, "value": r} for d, r, t in zip(days["date"], days["rule"], days["transit"]) if not int(t)]
