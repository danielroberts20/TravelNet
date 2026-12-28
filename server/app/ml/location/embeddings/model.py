"""
ml/location/embeddings/model.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Day embeddings and day types (loc_embeddings). Pure: shipped to the PC.

A day is the measures in MEASURES, any of which may be missing. Two methods turn a day into CODE_SIZE numbers:

  pca          standardise, then PCA. The bar.
  autoencoder  ml/nn/autoencoder.py: values plus a marker for each gap, scored on the values that were there.

The days are grouped on those numbers by consensus clustering: k-means on many random subsets, then the days that keep
landing together form a group, and a day that does so too seldom has no clear group. A 2-D map is drawn from the same
numbers, and each day gets its most similar other day with the measures the two share. The autoencoder is kept only if
it rebuilds held-out days better than PCA and its groups stay steadier when days are left out. Country, place, date and weather are deliberately not inputs, so that a
group is a kind of day rather than a destination.

  days             one row per finished day: date, then every measure (NaN where unknown)
  static_previous  the last run's groups and map positions (date, group, x, y), so both carry over
  static_groups    every group number ever used, so a retired one is not given out again
"""
from __future__ import annotations

import warnings
from pathlib import Path

import numpy as np
import pandas as pd

from ml.core import evaluate, onnx
from ml.core.spec import TrainResult
from ml.nn import autoencoder

VERSION = 1
METRIC = "rebuild_error"
PCA, AUTOENCODER = "pca", "autoencoder"
CODE_SIZE = 10                      # the same for both methods, so their rebuild errors compare
HOURS = range(7, 23)                # waking hours
BANDS = (("morning", 7, 12), ("afternoon", 12, 18), ("evening", 18, 23))

# (column, words for the card, log before standardising)
MEASURES = (
    *((f"away_{h:02d}", f"away from base at {h:02d}:00", False) for h in HOURS),
    ("places", "places visited", False),
    ("first_places", "places never visited before", False),
    ("max_km", "furthest from base (km)", True),
    ("distance_km", "distance covered (km)", True),
    ("walking_min", "minutes walking", True),
    ("driving_min", "minutes driving", True),
    ("base_changed", "changed base", False),
    ("transit", "travel day", False),
    ("novelty", "share of ground that was new", False),
    ("movement_entropy", "spread of movement", False),
    ("steps", "steps", False),
    ("active_kcal", "active energy (kcal)", False),
    ("flights", "flights of stairs", True),
    ("daylight_min", "minutes in daylight", False),
    ("walk_speed", "walking speed (km/h)", False),
    ("resting_hr", "resting heart rate", False),
    ("hrv_ms", "heart rate variability (ms)", False),
    ("sleep_hours", "hours slept", False),
    ("sleep_mid", "middle of the night's sleep (hour)", False),
    ("sleep_efficiency", "sleep efficiency (%)", False),
    ("deep_sleep", "hours of deep sleep", False),
    ("rem_sleep", "hours of REM sleep", False),
    ("workout_load", "workout load", True),
    ("spend", "money spent (£)", True),
    ("payments", "payments made", True),
    ("food_out", "spent eating out (£)", True),
    ("groceries", "spent on groceries (£)", True),
    ("transport", "spent on transport (£)", True),
    ("leisure", "spent on leisure and travel (£)", True),
    ("shopping", "spent on shopping (£)", True),
    ("photos", "photos taken", True),
    ("journal_entries", "journal entries", False),
)
NAMES = tuple(m[0] for m in MEASURES)
WORDS = {m[0]: m[1] for m in MEASURES}
LOGGED = {m[0] for m in MEASURES if m[2]}
COLUMNS = ["date", *NAMES]
PREVIOUS_COLUMNS = ["date", "group", "x", "y"]

MIN_SEEN = 0.5                      # a measure known on fewer of the days than this is left out of a training
CLIP = 5.0                          # standard deviations: one wild day does not set the scale
MIN_TRAIN_DAYS = 120
FOLD_FIRST, FOLD_DAYS = 90, 28      # walk-forward: first training window, then days judged per fold
ROUNDS, KEPT = 20, 0.8              # steadiness: groupings of random subsets, and their share of the days
GROUP_COUNTS = range(3, 9)          # numbers of groups tried
RUNS = 100                          # k-means runs behind one consensus, each on KEPT of the days
CLEAR = 0.6                         # a day with its group in fewer of the runs than this has no clear group
STEADY = 0.9                        # the most groups that are this steady are taken
MIN_GROUP = 8                       # days in the smallest group allowed
NEIGHBOURS = 5                      # a day new since training takes its group and map place from these
SAME_GROUP = 0.3                    # overlap (Jaccard) for a new group to take an old one's number
MATCHES, STANDS_OUT = 4, 4
CHECK_ROWS = 5


# ----------------------------------------------------------------------------- preparing the numbers

def matrix(days: pd.DataFrame, names=NAMES) -> np.ndarray:
    """The measures as numbers, NaN where unknown, long tails logged."""
    x = days.reindex(columns=list(names)).astype(float).to_numpy().copy()
    for i, name in enumerate(names):
        if name in LOGGED:
            x[:, i] = np.log1p(np.clip(x[:, i], 0, None))
    return x


def fit_scale(x: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)      # a column with no values
        mean, std = np.nanmean(x, axis=0), np.nanstd(x, axis=0)
    mean = np.where(np.isnan(mean), 0.0, mean)
    return mean, np.where(np.isnan(std) | (std < 1e-9), 1.0, std)


def scale(x: np.ndarray, mean: np.ndarray, std: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """(standardised values with gaps as 0, True where there was a value)."""
    seen = ~np.isnan(x)
    return np.where(seen, np.clip((x - mean) / std, -CLIP, CLIP), 0.0), seen


# ----------------------------------------------------------------------------- the two methods

def fit_pca(values: np.ndarray, seen: np.ndarray):
    """A function (values, seen) -> (code, rebuilt)."""
    from sklearn.decomposition import PCA as Pca
    model = Pca(n_components=min(CODE_SIZE, len(values) - 1, values.shape[1]), svd_solver="full").fit(values)
    center, parts = model.mean_, model.components_

    def run(v, s):
        code = (v - center) @ parts.T
        return code, code @ parts + center
    run.center, run.parts = center, parts
    return run


def fit_autoencoder(values: np.ndarray, seen: np.ndarray):
    net = autoencoder.fit(values, seen, CODE_SIZE)

    def run(v, s):
        return autoencoder.run(net, v, s)
    run.net = net
    return run


def consensus(code: np.ndarray, k: int, runs: int = RUNS) -> tuple[np.ndarray, np.ndarray]:
    """(group per day, -1 for none clear; how sure, 0 to 1). How sure is the share of runs in which the day landed
    with the other days of its group."""
    from sklearn.cluster import AgglomerativeClustering, KMeans
    n = len(code)
    rng = np.random.default_rng(11)
    together, both = np.zeros((n, n), np.float32), np.zeros((n, n), np.float32)
    for run in range(runs):
        kept = np.sort(rng.choice(n, int(KEPT * n), replace=False))
        one = np.eye(k, dtype=np.float32)[KMeans(k, n_init=1, random_state=run).fit_predict(code[kept])]
        together[np.ix_(kept, kept)] += one @ one.T
        both[np.ix_(kept, kept)] += 1
    share = together / np.maximum(both, 1)
    np.fill_diagonal(share, 1)
    labels = AgglomerativeClustering(k, metric="precomputed", linkage="average").fit_predict(1 - share)
    sure = np.array([(share[i, labels == labels[i]].sum() - 1) / max((labels == labels[i]).sum() - 1, 1)
                     for i in range(n)])
    return np.where(sure >= CLEAR, labels, -1), np.clip(sure, 0, 1)


def steadiness(fit, values: np.ndarray, seen: np.ndarray, full: dict[int, np.ndarray],
               rounds: int = ROUNDS) -> dict[int, float]:
    """For each number of groups in `full` (its grouping of all the days): how alike the grouping stays when a fifth of
    the days is left out, as the mean adjusted Rand index over the days with a clear group both times."""
    from sklearn.metrics import adjusted_rand_score
    rng = np.random.default_rng(autoencoder.SEED)
    scores: dict[int, list[float]] = {k: [] for k in full}
    for _ in range(rounds):
        kept = np.sort(rng.choice(len(values), int(KEPT * len(values)), replace=False))
        code = fit(values[kept], seen[kept])(values[kept], seen[kept])[0]
        for k, labels in full.items():
            again = consensus(code, k)[0]
            clear = (labels[kept] >= 0) & (again >= 0)
            scores[k].append(adjusted_rand_score(labels[kept][clear], again[clear]) if clear.sum() > 1 else 0.0)
    return {k: float(np.mean(v)) for k, v in scores.items()}


def grouping(fit, code: np.ndarray, values: np.ndarray, seen: np.ndarray) -> tuple[np.ndarray, np.ndarray, float]:
    """(group per day, how sure, steadiness) with the most groups that are steady and not tiny. Where none is steady
    enough, the steadiest; where every number of groups leaves a tiny group, no groups."""
    found = {k: consensus(code, k) for k in GROUP_COUNTS if k * MIN_GROUP <= len(code)}
    fair = {k: labels for k, (labels, _) in found.items()
            if min((int((labels == g).sum()) for g in set(labels.tolist()) - {-1}), default=0) >= MIN_GROUP
            and len(set(labels.tolist()) - {-1}) >= 2}
    if not fair:
        return np.full(len(code), -1), np.zeros(len(code)), 0.0
    steady = steadiness(fit, values, seen, fair)
    good = [k for k in fair if steady[k] >= STEADY]
    k = max(good) if good else max(fair, key=lambda k: steady[k])
    return found[k][0], found[k][1], steady[k]


def rebuild_error(fit, x: np.ndarray, dates: list[str]) -> float | None:
    """Mean squared error on days after the training window, standardised by that window, on known values only."""
    total, count = 0.0, 0
    index = {d: i for i, d in enumerate(dates)}
    for train_dates, test_dates in evaluate.walk_forward_splits(dates, FOLD_FIRST, FOLD_DAYS):
        fold, held = [index[d] for d in train_dates], [index[d] for d in test_dates]
        mean, std = fit_scale(x[fold])
        run = fit(*scale(x[fold], mean, std))
        values, seen = scale(x[held], mean, std)
        total += float((((run(values, seen)[1] - values) ** 2) * seen).sum())
        count += int(seen.sum())
    return total / count if count else None


def judge(fit, x: np.ndarray, dates: list[str]) -> tuple[dict, tuple]:
    """(scores, (the method fitted on every day, group per day, how sure))."""
    values, seen = scale(x, *fit_scale(x))
    run = fit(values, seen)
    labels, sure, steady = grouping(fit, run(values, seen)[0], values, seen)
    error = rebuild_error(fit, x, dates)
    return ({METRIC: None if error is None else round(error, 4), "steadiness": round(steady, 4),
             "groups": len(set(labels.tolist()) - {-1}), "grouped_share": round(float((labels >= 0).mean()), 4)},
            (run, labels, sure))


def choose(model_scores: dict, simple_scores: dict) -> str:
    """The autoencoder only if it is better on both counts."""
    if (model_scores and evaluate.better(model_scores.get(METRIC), simple_scores.get(METRIC), False)
            and model_scores["steadiness"] > simple_scores["steadiness"]):
        return AUTOENCODER
    return PCA


# ----------------------------------------------------------------------------- keeping numbers and map places

def renumber(labels: np.ndarray, dates: list[str], previous: dict[str, int], used: set[int]) -> np.ndarray:
    """Give each new group the number of the old group it overlaps most, so a group keeps its number between
    trainings. A group like none before gets a number never used."""
    new = {g: {d for d, label in zip(dates, labels) if label == g} for g in set(labels.tolist()) - {-1}}
    shared = set(dates) & set(previous)
    old = {g: {d for d in shared if previous[d] == g} for g in set(previous.values()) - {-1}}
    pairs = sorted(((len(a & b) / len((a & shared) | b), g, h) for g, a in new.items() for h, b in old.items()
                    if a & b), key=lambda p: (-p[0], p[1], p[2]))
    taken: dict[int, int] = {}
    for overlap, g, h in pairs:
        if overlap >= SAME_GROUP and g not in taken and h not in taken.values():
            taken[g] = h
    following = max(used | set(previous.values()) | {-1}) + 1
    for g in sorted(set(new) - set(taken), key=lambda g: min(new[g])):
        taken[g], following = following, following + 1
    return np.array([taken.get(g, -1) for g in labels.tolist()])


def _nearest(code: np.ndarray, others: np.ndarray, k: int = NEIGHBOURS) -> tuple[np.ndarray, np.ndarray]:
    distance = np.linalg.norm(others - code, axis=1)
    order = np.argsort(distance, kind="stable")[:k]
    return order, distance[order]


def layout(code: np.ndarray, before: np.ndarray) -> np.ndarray:
    """2-D positions, one per day: UMAP started from `before` (NaN for a new day), so the map keeps its shape between
    trainings. Without UMAP (away from the PC), the first two directions of the codes."""
    try:
        import umap
    except ImportError:
        centred = code - code.mean(axis=0)
        return centred @ np.linalg.svd(centred, full_matrices=False)[2][:2].T
    known = ~np.isnan(before).any(axis=1)
    init = "spectral"
    if known.sum() >= NEIGHBOURS:
        init = before.copy()
        for i in np.flatnonzero(~known):
            near, _ = _nearest(code[i], code[known])
            init[i] = before[known][near].mean(axis=0)
        init = init.astype(np.float32)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", UserWarning)         # a fixed seed means one thread
        return umap.UMAP(n_neighbors=15, min_dist=0.2, init=init, random_state=autoencoder.SEED, n_jobs=1,
                         compatibility_layout=True).fit_transform(code)


# ----------------------------------------------------------------------------- training

def train(frames: dict, out_dir: Path) -> TrainResult:
    days = frames["days"].sort_values("date").reset_index(drop=True)
    dates = [str(d) for d in days["date"]]
    x = matrix(days)
    kept = (~np.isnan(x)).mean(axis=0) >= MIN_SEEN
    names, x = tuple(n for n, k in zip(NAMES, kept) if k), x[:, kept]
    with_torch = autoencoder.available()

    simple_scores, simple_fit = judge(fit_pca, x, dates)
    model_scores, model_fit = judge(fit_autoencoder, x, dates) if with_torch else ({}, None)
    method = choose(model_scores, simple_scores)

    mean, std = fit_scale(x)
    values, seen = scale(x, mean, std)
    run, found, sure = model_fit if method == AUTOENCODER else simple_fit
    code = run(values, seen)[0]
    saved = {"method": np.array(method), "inputs": np.array(names), "mean": mean, "std": std}
    if method == AUTOENCODER:
        inputs = np.hstack([values, seen])[:CHECK_ROWS].astype(np.float32)
        blob = autoencoder.to_onnx(run.net)                  # moves the network to the CPU
        expected = autoencoder.run(run.net, values[:CHECK_ROWS], seen[:CHECK_ROWS])[0]
        onnx.verify(blob, inputs, expected)
        saved.update(network=np.frombuffer(blob, dtype=np.uint8), check_inputs=inputs, check_codes=expected)
    else:
        saved.update(center=run.center, parts=run.parts)

    before = {r.date: r for r in frames["static_previous"].itertuples()}
    previous = {d: int(r.group) for d, r in before.items() if not np.isnan(r.group)}
    used = {int(g) for g in frames["static_groups"]["group"]}
    labels = renumber(found, dates, previous, used)
    positions = np.array([[before[d].x, before[d].y] if d in before else [np.nan, np.nan] for d in dates], dtype=float)
    saved.update(dates=np.array(dates), codes=code, labels=labels, sure=sure, xy=layout(code, positions))
    np.savez_compressed(out_dir / "embeddings.npz", **saved)

    params = {"method": method, "code_size": CODE_SIZE, "measures": len(names), "days": len(dates),
              "autoencoder": "trained" if with_torch else "not available here",
              "device": autoencoder.device() if with_torch else "cpu"}
    return TrainResult(scores=model_scores, simple_scores=simple_scores, artefact="embeddings.npz", params=params,
                       days_used=len(dates), features_used=len(names))


# ----------------------------------------------------------------------------- every night, on the Pi

def _shown(days: pd.DataFrame) -> tuple[list[tuple[str, str]], np.ndarray]:
    """The measures a card speaks about, with the hours folded into morning, afternoon and evening."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)      # a band with no known hour
        columns = [np.nanmean(days[[f"away_{h:02d}" for h in range(first, last)]].to_numpy(float), axis=1)
                   for _, first, last in BANDS]
    keys = [(f"away_{name}", f"share of the {name} away from base") for name, _, _ in BANDS]
    rest = [n for n in NAMES if not n.startswith("away_")]
    columns += [days[n].to_numpy(float) for n in rest]
    keys += [(n, WORDS[n]) for n in rest]
    return keys, np.column_stack(columns) if len(days) else np.empty((0, len(keys)))


def _number(value: float):
    return None if np.isnan(value) else round(float(value), 2)


def _matches(keys, raw, z, i: int, j: int) -> list[dict]:
    """The unusual things day i and day j have in common."""
    with np.errstate(invalid="ignore"):
        alike = (np.abs(z[i] - z[j]) <= 0.5) & (np.abs(z[i] + z[j]) / 2 >= 0.5)
    order = sorted(np.flatnonzero(alike), key=lambda k: -abs(z[i, k] + z[j, k]))[:MATCHES]
    return [{"key": keys[k][0], "label": keys[k][1], "this": _number(raw[i, k]), "that": _number(raw[j, k])}
            for k in order]


def _stands_out(keys, raw, z, members: np.ndarray) -> list[dict]:
    """The measures on which a group's days differ most from all days."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)
        shift, mean, usual = np.nanmean(z[members], axis=0), np.nanmean(raw[members], axis=0), np.nanmean(raw, axis=0)
    order = sorted((k for k in range(len(keys)) if not np.isnan(shift[k]) and abs(shift[k]) >= 0.3),
                   key=lambda k: -abs(shift[k]))[:STANDS_OUT]
    return [{"key": keys[k][0], "label": keys[k][1], "group": _number(mean[k]), "usual": _number(usual[k]),
             "higher": bool(shift[k] > 0)} for k in order]


def predict(artefact: Path | None, frames: dict) -> list[dict]:
    """One row per day (date, code, x, y, group, sure, error, similar, matches), after a first row holding the groups.
    A day the training saw keeps its group, how sure that is, and its map place; a newer one takes its group and place
    from its nearest days."""
    days = frames["days"].sort_values("date").reset_index(drop=True)
    if artefact is None or not len(days):
        return []
    with np.load(artefact, allow_pickle=False) as saved:
        a = {name: saved[name] for name in saved.files}
    values, seen = scale(matrix(days, [str(n) for n in a["inputs"]]), a["mean"], a["std"])
    if str(a["method"]) == AUTOENCODER:
        session = onnx.load(a["network"].tobytes())
        onnx.verify(session, a["check_inputs"], a["check_codes"], tolerance=1e-4)
        code, rebuilt = session.run(None, {"x": np.hstack([values, seen]).astype(np.float32)})
    else:
        code = (values - a["center"]) @ a["parts"].T
        rebuilt = code @ a["parts"] + a["center"]
    error = (((rebuilt - values) ** 2) * seen).sum(axis=1) / np.clip(seen.sum(axis=1), 1, None)

    trained = {str(d): i for i, d in enumerate(a["dates"])}
    group, sure, xy = np.full(len(days), -1), np.full(len(days), np.nan), np.zeros((len(days), 2))
    for i, day in enumerate(days["date"]):
        if str(day) in trained:
            j = trained[str(day)]
            group[i], sure[i], xy[i] = a["labels"][j], a["sure"][j], a["xy"][j]
            continue
        near, distance = _nearest(code[i], a["codes"])
        weight = 1 / (distance + 1e-6)
        xy[i] = weight @ a["xy"][near] / weight.sum()
        found, count = np.unique(a["labels"][near], return_counts=True)
        if found[count.argmax()] >= 0 and count.max() > len(near) / 2:
            group[i] = found[count.argmax()]

    keys, raw = _shown(days)
    mean, std = fit_scale(raw)
    z = (raw - mean) / std
    groups = [{"group": int(g), "n_days": int((group == g).sum()),
               "missing_share": round(float(1 - seen[group == g].mean()), 3),
               "stands_out": _stands_out(keys, raw, z, group == g)} for g in sorted(set(group.tolist()) - {-1})]
    rows: list[dict] = [{"groups": groups}]
    for i, day in enumerate(days["date"]):
        similar, matches = None, []
        if len(days) > 1:
            near, _ = _nearest(code[i], code, 2)
            j = int(near[near != i][0])
            similar, matches = str(days["date"][j]), _matches(keys, raw, z, i, j)
        rows.append({"date": str(day), "code": [round(float(v), 4) for v in code[i]], "x": float(xy[i, 0]),
                     "y": float(xy[i, 1]), "group": int(group[i]), "sure": _number(sure[i]), "error": round(float(error[i]), 4),
                     "similar": similar, "matches": matches})
    return rows


def simple(frames: dict) -> list[dict]:
    """Nothing until a training has run: the bar (PCA) is inside the trained file, judged against the autoencoder."""
    return []


def score(predicted: list, actual: list) -> dict:
    """There is no right answer to score a day type against."""
    return {}
