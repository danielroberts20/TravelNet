"""
ml/location/place_clusters/model.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Groups stops into places from where they are, and nothing else. Pure: nothing from database, config or notifications.

Frames:
  stops  (date, start_ts, lat, lon, country, place, feature_version). `place` is what the owner calls where the stop
         was ("p<id>", "s<id>" inside a sub-place, or ""). It is used to score, never to group.

The model is HDBSCAN on the great-circle distances between one country's stops. The simple method starts a group at the
oldest stop not near one and adds each later stop to the nearest start within SIMPLE_RADIUS_M. Both then finish the same
way: groups whose centres are within MERGE_M are joined, no stop stays further than MAX_RADIUS_M from its group's centre,
and a group needs MIN_STOPS stops. The rest stay ungrouped (-1).

Score (place_match): walk forward a week at a time. Each new stop joins an earlier group it is within reach of; the
earlier stops grouped with it are compared with the earlier stops at its named place (BCubed F1, 1 is perfect).
"""
from __future__ import annotations

from collections import Counter

import numpy as np
import pandas as pd
from sklearn.cluster import HDBSCAN

from ml.core import evaluate
from ml.core.spec import TrainResult

VERSION = 1                     # bump when features, code or method settings change
MIN_STOPS = 2
MIN_SAMPLES = 5                 # the best of 2, 3 and 5 on the walk-forward weeks
SIMPLE_RADIUS_M = 50
MERGE_M = 100
MAX_RADIUS_M = 200              # without a limit HDBSCAN can call stops kilometres apart one group
REACH_M = 50                    # a new stop joins a group this close to its centre, or as close as its furthest stop
MIN_TRAIN_DAYS = 28
TEST_DAYS = 7
EARTH_M = 6_371_000
ARTEFACT = "assignments.csv.gz"
PARAMS = {"min_cluster_size": MIN_STOPS, "min_samples": MIN_SAMPLES, "merge_m": MERGE_M,
          "max_radius_m": MAX_RADIUS_M, "simple_radius_m": SIMPLE_RADIUS_M}


def metres(lat1, lon1, lat2, lon2):
    """Great-circle distance; takes numbers or arrays."""
    a1, o1, a2, o2 = (np.radians(np.asarray(v, dtype=float)) for v in (lat1, lon1, lat2, lon2))
    h = np.sin((a2 - a1) / 2) ** 2 + np.cos(a1) * np.cos(a2) * np.sin((o2 - o1) / 2) ** 2
    return 2 * EARTH_M * np.arcsin(np.sqrt(h))


def centre(lat: np.ndarray, lon: np.ndarray) -> tuple[float, float]:
    """The median point: one odd stop does not drag it."""
    return float(np.median(lat)), float(np.median(lon))


def hdbscan_groups(lat: np.ndarray, lon: np.ndarray) -> np.ndarray:
    if len(lat) <= MIN_SAMPLES:
        return np.full(len(lat), -1)
    table = metres(lat[:, None], lon[:, None], lat[None, :], lon[None, :])
    return HDBSCAN(min_cluster_size=MIN_STOPS, min_samples=MIN_SAMPLES, metric="precomputed",
                   copy=True).fit_predict(table)


def radius_groups(lat: np.ndarray, lon: np.ndarray) -> np.ndarray:
    labels, seeds = np.full(len(lat), -1), []
    for i in range(len(lat)):
        if seeds:
            away = metres(lat[i], lon[i], lat[seeds], lon[seeds])
            if away.min() <= SIMPLE_RADIUS_M:
                labels[i] = int(away.argmin())
                continue
        labels[i] = len(seeds)
        seeds.append(i)
    return labels


def _capped(labels, lat, lon) -> np.ndarray:
    """Drop the stops too far from their group's centre, then the groups left too small."""
    out = labels.copy()
    for k in sorted(set(out.tolist()) - {-1}):
        while True:
            members = np.where(out == k)[0]
            if len(members) < MIN_STOPS:
                out[members] = -1
                break
            away = metres(*centre(lat[members], lon[members]), lat[members], lon[members])
            if away.max() <= MAX_RADIUS_M:
                break
            far = members[away > MAX_RADIUS_M]
            out[far] = -1
    return out


def _merged(labels, lat, lon) -> np.ndarray:
    """Join groups whose centres are within MERGE_M of each other."""
    ids = sorted(set(labels.tolist()) - {-1})
    if len(ids) < 2:
        return labels
    centres = np.array([centre(lat[labels == k], lon[labels == k]) for k in ids])
    near = metres(centres[:, None, 0], centres[:, None, 1], centres[None, :, 0], centres[None, :, 1]) <= MERGE_M
    parent = list(range(len(ids)))

    def root(i):
        while parent[i] != i:
            i = parent[i]
        return i

    for i, j in zip(*np.nonzero(np.triu(near, 1))):
        a, b = root(int(i)), root(int(j))
        parent[max(a, b)] = min(a, b)
    out = labels.copy()
    for i, k in enumerate(ids):
        out[labels == k] = ids[root(i)]
    return out


def group(stops: pd.DataFrame, method=hdbscan_groups) -> np.ndarray:
    """A group number for each row (-1: ungrouped), country by country, numbers unique across countries."""
    out = np.full(len(stops), -1)
    lat, lon = stops["lat"].to_numpy(float), stops["lon"].to_numpy(float)
    country = stops["country"].fillna("").astype(str).to_numpy()
    used = 0
    for code in sorted(set(country)):
        rows = np.where(country == code)[0]
        found = method(lat[rows], lon[rows])
        found = _capped(_merged(_capped(found, lat[rows], lon[rows]), lat[rows], lon[rows]), lat[rows], lon[rows])
        for k in sorted(set(found.tolist()) - {-1}):
            out[rows[found == k]] = used
            used += 1
    return out


def reach(stops: pd.DataFrame, labels: np.ndarray, new: pd.DataFrame) -> np.ndarray:
    """The group each new stop falls within reach of, among those of its own country, else -1."""
    lat, lon = stops["lat"].to_numpy(float), stops["lon"].to_numpy(float)
    country = stops["country"].fillna("").astype(str).to_numpy()
    groups = []
    for k in sorted(set(labels.tolist()) - {-1}):
        members = np.where(labels == k)[0]
        c = centre(lat[members], lon[members])
        groups.append((k, country[members[0]], c, max(REACH_M, metres(*c, lat[members], lon[members]).max())))
    out = np.full(len(new), -1)
    for i, (a, o, code) in enumerate(zip(new["lat"], new["lon"], new["country"].fillna("").astype(str))):
        near = [(float(metres(a, o, *c)), k) for k, land, c, limit in groups
                if land == code and metres(a, o, *c) <= limit]
        if near:
            out[i] = min(near)[1]
    return out


def place_match(past_places, past_labels, new_places, new_labels) -> list[float]:
    """For each new stop, how well the earlier stops grouped with it match those at its place (BCubed F1, the stop
    itself counted in both)."""
    at_place = Counter(p for p in past_places if p)
    in_group = Counter(k for k in past_labels if k != -1)
    both = Counter((k, p) for k, p in zip(past_labels, past_places) if k != -1 and p)
    out = []
    for place, k in zip(new_places, new_labels):
        grouped = 1 + in_group[k] if k != -1 else 1
        named = 1 + at_place[place] if place else 1
        shared = 1 + (both[(k, place)] if k != -1 and place else 0)
        out.append(2 * shared / (grouped + named))
    return out


def train(frames, out_dir) -> TrainResult:
    """Score both methods walking forward a week at a time, then group every stop."""
    stops = frames["stops"].sort_values("start_ts").reset_index(drop=True)
    found = {hdbscan_groups: [], radius_groups: []}
    for past_days, test_days in evaluate.walk_forward_splits(stops["date"], MIN_TRAIN_DAYS, TEST_DAYS):
        past, new = stops[stops["date"].isin(past_days)], stops[stops["date"].isin(test_days)]
        for method, scores in found.items():
            labels = group(past, method)
            scores += place_match(past["place"].fillna(""), labels, new["place"].fillna(""), reach(past, labels, new))
    if not found[hdbscan_groups]:
        raise ValueError("Not enough days of stops to test the place clusters")
    pd.DataFrame({"start_ts": stops["start_ts"], "cluster": group(stops)}).to_csv(out_dir / ARTEFACT, index=False)
    model_score, simple_score = (float(np.mean(found[m])) for m in (hdbscan_groups, radius_groups))
    return TrainResult({"place_match": model_score}, {"place_match": simple_score}, ARTEFACT, dict(PARAMS),
                       days_used=int(stops["date"].nunique()), features_used=2)


def _rows(stops: pd.DataFrame, labels) -> list[dict]:
    return [{"start_ts": ts, "cluster": int(k)} for ts, k in zip(stops["start_ts"], labels) if k != -1]


def predict(artefact, frames) -> list[dict]:
    """The training run's groups, with each stop made since joined to one it is within reach of."""
    stops = frames["stops"].reset_index(drop=True)
    if not len(stops):
        return []
    saved = pd.read_csv(artefact)
    known = dict(zip(saved["start_ts"], saved["cluster"]))
    labels = np.array([known.get(ts, -1) for ts in stops["start_ts"]])
    new = ~stops["start_ts"].isin(known.keys()).to_numpy()
    labels[new] = reach(stops[~new], labels[~new], stops[new])
    return _rows(stops, labels)


def simple(frames) -> list[dict]:
    stops = frames["stops"].sort_values("start_ts").reset_index(drop=True)
    return _rows(stops, group(stops, radius_groups)) if len(stops) else []


def score(predicted, actual) -> dict:
    """The runner's live score. Groups make no daily predictions, so the walk-forward score is the only one."""
    return {"place_match": float(np.mean(predicted)) if len(predicted) else float("nan")}
