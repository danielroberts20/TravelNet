"""
ml/location/gps_clean/model.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Cleans a stretch of GPS. Pure: numpy only, no database, no config.

Three parts, each independent of the others:

  still or moving  a two-state hidden Markov model on how far the phone got in a minute, the speed it reported and its
                   motion label. A still stretch collapses to its median point, so drift draws a dot.
  spikes           one or more fixes that jump away and come straight back faster than the reported speed explains.
  classifier       a gradient-boosted model's chance that a fix is misplaced. Logged only: it also hits real short
                   trips, so nothing is removed on its word.

The numbers come from fit(): "still" is learned from hours slept through, "moving" from recorded workouts and hours
of busy walking. Workouts alone teach it that only brisk walking is movement, and half of real walking disappears.
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np

STILL, MOVING = 0, 1
GAP_S = 300.0                # a longer silence says little about the state before it
ANCHOR_GAP_S = 3600.0        # a longer silence starts a new still stretch
SWITCH_COST = 6.0            # evidence needed to change state
GAP_SWITCH_COST = 0.5        # and after a gap
MOVING_BIAS = 4.0            # leans towards moving, so slow walking is kept
SCORE_RANGE = (-12.0, 5.0)   # one odd fix cannot outvote its neighbours
ANCHOR_SPLIT_M = 60.0        # a still stretch whose halves sit further apart than this is two stretches
ANCHOR_SPLIT_MIN = 40        # fixes
SPIKE_MIN_M = 30.0
SPIKE_MAX_FIXES = 120
SPIKE_MAX_S = 900.0
SPIKE_RETURN = 0.35          # the way back ends within this share of the jump
SPIKE_SPEED_FACTOR, SPIKE_SPEED_MARGIN = 3.0, 3.0    # a jump is impossible above factor * reported speed + margin (m/s)
MISPLACED_M, WELL_PLACED_M = 30.0, 15.0              # labels for the classifier; in between is left out
FALSE_ALARM_RATE = 0.005     # share of good training fixes the classifier's threshold lets through
MOTIONS = ("driving", "driving,stationary", "walking", "stationary", "", "cycling", "running")
M_PER_DEG = np.pi / 180 * 6371000


@dataclass
class Fixes:
    """Parallel arrays, oldest first. Unknown numbers are NaN."""
    ids: np.ndarray
    t: np.ndarray            # epoch seconds
    lat: np.ndarray
    lon: np.ndarray
    acc: np.ndarray
    speed: np.ndarray        # m/s, NaN when the phone did not know
    motion: np.ndarray       # index into MOTIONS
    alt: np.ndarray
    vacc: np.ndarray
    wifi: np.ndarray

    def __len__(self) -> int:
        return len(self.t)


@dataclass
class Cleaned:
    lat: np.ndarray
    lon: np.ndarray
    state: np.ndarray        # STILL or MOVING
    spike: np.ndarray        # bool
    misplaced: np.ndarray    # the classifier's chance, NaN without one


def motion_code(raw: str | None) -> int:
    """The position in MOTIONS of Overland's label, such as '["driving", "stationary"]'."""
    found = [m for m in ("driving", "walking", "cycling", "running", "stationary") if m in (raw or "")]
    if found[:1] == ["driving"]:
        return 1 if "stationary" in found else 0
    return MOTIONS.index(found[0]) if found else MOTIONS.index("")


def metres(lat1, lon1, lat2, lon2):
    return np.hypot((lat1 - lat2) * M_PER_DEG, (lon1 - lon2) * M_PER_DEG * np.cos(np.radians(lat1)))


def net_speed(f: Fixes, secs: float) -> np.ndarray:
    """Straight-line speed from ``secs`` before each fix to ``secs`` after it. Drift goes nowhere, walking does."""
    i = np.searchsorted(f.t, f.t - secs)
    j = np.searchsorted(f.t, f.t + secs, "right") - 1
    return metres(f.lat[i], f.lon[i], f.lat[j], f.lon[j]) / np.maximum(f.t[j] - f.t[i], 5)


def _steps(f: Fixes) -> tuple[np.ndarray, np.ndarray]:
    """Metres and seconds from the fix before."""
    if not len(f):
        return np.zeros(0), np.zeros(0)
    return (np.r_[0, metres(f.lat[1:], f.lon[1:], f.lat[:-1], f.lon[:-1])], np.r_[999, np.diff(f.t)])


# --- still or moving ------------------------------------------------------------------------------------------------

def signals(f: Fixes) -> np.ndarray:
    """Two columns: log net speed, and log reported speed (net speed where the phone gave none)."""
    net = net_speed(f, 30)
    return np.log(np.c_[net, np.where(np.isnan(f.speed), net, f.speed)] + 0.05)


def fit_state(x: np.ndarray, motion: np.ndarray) -> dict:
    counts = np.bincount(motion, minlength=len(MOTIONS)) + 5
    return {"mean": x.mean(axis=0).tolist(), "sd": np.maximum(x.std(axis=0), 0.3).tolist(),
            "motion": np.log(counts / counts.sum()).tolist(), "fixes": int(len(x))}


def states(f: Fixes, params: dict) -> np.ndarray:
    from ml.nn.hmm import viterbi
    if not len(f):
        return np.zeros(0, int)
    x, scores = signals(f), []
    for name in ("still", "moving"):
        p = params[name]
        sd = np.array(p["sd"])
        gauss = -0.5 * ((x - np.array(p["mean"])) / sd) ** 2 - np.log(sd)
        scores.append(gauss[:, 0] + 0.5 * gauss[:, 1] + 0.5 * np.array(p["motion"])[f.motion])
    scores = np.clip(np.c_[tuple(scores)], *SCORE_RANGE)
    scores[:, MOVING] += MOVING_BIAS
    cost = np.where(_steps(f)[1] > GAP_S, GAP_SWITCH_COST, SWITCH_COST)
    return np.array(viterbi(scores, cost), int)


def collapse(f: Fixes, state: np.ndarray, use: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Positions with every still stretch moved to its median. Fixes outside ``use`` keep their own position."""
    lat, lon = f.lat.copy(), f.lon.copy()
    idx = np.flatnonzero(use)
    if not len(idx):
        return lat, lon
    edges = np.flatnonzero(np.r_[True, (np.diff(state[idx]) != 0) | (np.diff(f.t[idx]) > ANCHOR_GAP_S), True])
    todo = [idx[a:b] for a, b in zip(edges[:-1], edges[1:]) if state[idx[a]] == STILL]
    while todo:
        q = todo.pop()
        if len(q) > ANCHOR_SPLIT_MIN:
            a, b = q[:len(q) // 2], q[len(q) // 2:]
            if metres(np.median(f.lat[a]), np.median(f.lon[a]), np.median(f.lat[b]), np.median(f.lon[b])) > ANCHOR_SPLIT_M:
                todo += [a, b]
                continue
        lat[q], lon[q] = np.median(f.lat[q]), np.median(f.lon[q])
    return lat, lon


# --- spikes ---------------------------------------------------------------------------------------------------------

def spikes(f: Fixes) -> np.ndarray:
    """Marks the fixes of every out-and-back that starts and ends with a jump the reported speed cannot explain."""
    n = len(f)
    out = np.zeros(n, bool)
    step, dt = _steps(f)
    jumps = np.flatnonzero(step > SPIKE_MIN_M)
    found = []
    for q, a in enumerate(jumps):
        ends = jumps[q + 1:q + 1 + SPIKE_MAX_FIXES]
        ends = ends[(ends - a <= SPIKE_MAX_FIXES) & (f.t[ends] - f.t[a - 1] < SPIKE_MAX_S)]
        for b in ends:
            back = metres(f.lat[a - 1], f.lon[a - 1], f.lat[b], f.lon[b])
            if back >= SPIKE_RETURN * min(step[a], step[b]):
                continue
            away = metres(f.lat[a - 1], f.lon[a - 1], f.lat[a:b], f.lon[a:b]).min()
            if away > SPIKE_MIN_M and away * SPIKE_RETURN > back:
                found.append((b - a, a, b))
    seen = np.zeros(n, bool)
    for _, a, b in sorted(found, key=lambda e: -e[0]):          # the longest first; those inside it are part of it
        if seen[a:b].any():
            continue
        seen[a:b] = True
        reported = f.speed[a - 1:b + 1]
        top = np.nanmax(reported) if (~np.isnan(reported)).any() else 0.0
        if max(step[a] / dt[a], step[b] / dt[b]) > SPIKE_SPEED_FACTOR * top + SPIKE_SPEED_MARGIN:
            out[a:b] = True
    return out


# --- classifier -----------------------------------------------------------------------------------------------------

def features(f: Fixes) -> np.ndarray:
    n = len(f)
    if not n:
        return np.zeros((0, 18))
    before, dt = _steps(f)
    after, dt_after = np.r_[before[1:], 0], np.r_[dt[1:], 999]
    across = np.zeros(n)
    if n > 2:
        across[1:-1] = metres(f.lat[2:], f.lon[2:], f.lat[:-2], f.lon[:-2])
    return np.c_[f.acc, f.vacc, f.speed, f.motion, f.wifi, before, dt, after, dt_after, across, before / dt,
                 after / dt_after, net_speed(f, 60), net_speed(f, 300), before / np.maximum(f.acc, 3),
                 np.r_[0, np.diff(f.alt)], np.r_[f.acc[0], f.acc[:-1]], np.r_[f.acc[1:], f.acc[-1]]]


def fit_classifier(x: np.ndarray, misplaced: np.ndarray):
    """(model, threshold)"""
    from sklearn.ensemble import HistGradientBoostingClassifier
    clf = HistGradientBoostingClassifier(max_iter=150, learning_rate=0.08, class_weight="balanced", random_state=0)
    clf.fit(x, misplaced)
    good = clf.predict_proba(x[misplaced == 0])[:, 1]
    return clf, float(np.quantile(good, 1 - FALSE_ALARM_RATE))


# --- all of it ------------------------------------------------------------------------------------------------------

def clean(f: Fixes, params: dict, classifier=None) -> Cleaned:
    spike, state = spikes(f), states(f, params)
    lat, lon = collapse(f, state, ~spike)
    chance = np.full(len(f), np.nan)
    if classifier is not None and len(f):
        chance = classifier.predict_proba(features(f))[:, 1]
    return Cleaned(lat, lon, state, spike, chance)


def path_metres(t, lat, lon, use, top_speed: float | None = None) -> float:
    """Length of the track through the fixes in ``use``, leaving out silences (and steps above ``top_speed``)."""
    i = np.flatnonzero(use)
    if len(i) < 2:
        return 0.0
    d, dt = metres(lat[i[1:]], lon[i[1:]], lat[i[:-1]], lon[i[:-1]]), np.diff(t[i])
    ok = dt < GAP_S
    if top_speed is not None:
        ok &= d <= top_speed * np.maximum(dt, 1)
    return float(d[ok].sum())
