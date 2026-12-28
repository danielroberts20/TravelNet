"""
ml/location/settling/model.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
How many days after a move until a measure is back to usual. Pure: nothing from database, config or notifications.

Frames:
  days          one row per finished day: (date, transit, MEASURES).
  static_moves  one row per move: (date, before, after, shift_hours). `before` and `after` are the calendar days of the
                trip on each side, `after` stopping at the next move and at WINDOW_DAYS; `shift_hours` is the change of
                time zone, positive eastwards.

Each measure after each move is fitted as value = usual + jump * exp(-day / tau). The usual level and the jump belong to
the move; tau, how fast it wears off, is shared by all moves. A move's jump is pulled toward the typical one, more so
the fewer days it has. For sleep midpoint the typical jump grows with the time zone change (jet lag). Transit days are
left out. tau is found by trying every value on a grid, so no optimiser is needed.

The simple method is the plain day-by-day values with no curve. A number of days is given for a measure only when
MIN_MOVES moves have enough readings on both sides and the range of tau is narrower than tau itself.

Judged by leaving one move out: predict its first 21 days from the other moves' tau and typical jump, against saying it
was at its usual level from the first day. The score is the ratio of the two errors, so below 1 is better.
"""
from __future__ import annotations

import json
from datetime import date

import numpy as np
import pandas as pd

from ml.core.spec import TrainResult

VERSION = 1
ARTEFACT = "settling.npz"
MEASURES = ("sleep_midpoint", "sleep_hours", "resting_hr", "hrv", "steps", "spend", "hours_away")
JET_LAG = "sleep_midpoint"
METRIC = "move_error_ratio"
DAY_COLUMNS = ("date", "transit", *MEASURES)
MOVE_COLUMNS = ("date", "before", "after", "shift_hours")

WINDOW_DAYS = 60
MIN_BEFORE, MIN_AFTER, MIN_MOVES = 14, 21, 4
READ_SHARE = 2 / 3                       # of those days that must have a reading
MIN_FIT_DAYS = 14                        # readings a move needs to help choose tau
USUAL_DAYS = 7                           # readings after MIN_AFTER needed to say what usual was
TAUS = np.geomspace(0.5, 30.0, 80)       # days
PULL_DAYS = 7                            # weight of the typical jump, in days of the move's own readings
BOOTSTRAPS, BLOCK = 200, 3
NEAR, OUTLIER_SPREADS = 3, 3.0           # a reading this far from those around it is pulled in before fitting
PARAMS = {"window_days": WINDOW_DAYS, "pull_days": PULL_DAYS, "bootstraps": BOOTSTRAPS, "block": BLOCK,
          "min_moves": MIN_MOVES}


def _clip(y: np.ndarray) -> np.ndarray:
    """Pull in single odd days (a flight booking, a lost night). Judged against the days around each, so that the jump
    after a move, which the days around it share, is kept."""
    near = np.array([np.median(y[max(i - NEAR, 0):i + NEAR + 1]) for i in range(len(y))])
    spread = 1.4826 * np.median(np.abs(y - near))
    return y if spread <= 0 else np.clip(y, near - OUTLIER_SPREADS * spread, near + OUTLIER_SPREADS * spread)


def readings(days: pd.DataFrame, moves: pd.DataFrame, measure: str) -> list[dict]:
    """For each move: `d` and `y`, the days since it and the readings, and how many readings preceded it."""
    every = {date.fromisoformat(str(day)).toordinal(): (float(v), int(t))
             for day, v, t in zip(days["date"], days[measure], days["transit"]) if not pd.isna(v)}
    at = {day: v for day, (v, transit) in every.items() if not transit}
    out = []
    for m in moves.itertuples(index=False):
        first = date.fromisoformat(str(m.date)).toordinal()
        d = np.array([k for k in range(int(m.after)) if first + k in at], dtype=float)
        y = np.array([at[first + int(k)] for k in d], dtype=float)
        out.append({"date": str(m.date), "shift": float(m.shift_hours), "before": int(m.before), "after": int(m.after),
                    "d": d, "y": y, "read_before": sum(first - k in every for k in range(1, MIN_BEFORE + 1))})
    return out


def counts(r: dict) -> bool:
    """Whether a move has enough on both sides to count toward the number."""
    return (r["before"] >= MIN_BEFORE and r["after"] >= MIN_AFTER and r["read_before"] >= READ_SHARE * MIN_BEFORE
            and int((r["d"] < MIN_AFTER).sum()) >= READ_SHARE * MIN_AFTER)


def _solve(d: np.ndarray, y: np.ndarray, taus: np.ndarray):
    """(jump, squared error) of the best curve at each tau, all at once."""
    x = np.exp(-d[None, :] / taus[:, None])
    xc = x - x.mean(axis=1, keepdims=True)
    yc = y - y.mean()
    sxx, sxy = (xc ** 2).sum(axis=1), xc @ yc
    jump = np.divide(sxy, sxx, out=np.zeros_like(sxy), where=sxx > 1e-9)
    return jump, float(yc @ yc) - jump * sxy


def shared_tau(segments: list[tuple]) -> tuple[int, np.ndarray]:
    """(index into TAUS, each move's own jump there) for the tau with the least error over all moves."""
    solved = [_solve(d, y, TAUS) for d, y in segments]
    best = int(np.argmin(sum(error for _, error in solved)))
    return best, np.array([jump[best] for jump, _ in solved])


def typical_jump(measure: str, jumps: np.ndarray, n: np.ndarray, shifts: np.ndarray) -> float:
    """The typical jump: per hour of time zone change for sleep midpoint, otherwise in the measure's own unit."""
    if measure == JET_LAG:
        weight = float(np.sum(n * shifts ** 2))
        return float(np.sum(n * jumps * shifts) / weight) if weight > 0 else 0.0
    return float(np.average(jumps, weights=n))


def jump_for(measure: str, typical: float, shift: float) -> float:
    return typical * shift if measure == JET_LAG else typical


def pulled(own: float, n: int, typical: float) -> float:
    return (n * own + PULL_DAYS * typical) / (n + PULL_DAYS)


def _resample(rng, d: np.ndarray, y: np.ndarray):
    """A moving-block bootstrap: days near each other go together, as they are not independent."""
    n = len(d)
    starts = rng.integers(0, n, size=-(-n // BLOCK))
    i = ((starts[:, None] + np.arange(BLOCK)) % n).ravel()[:n]
    return d[i], y[i]


def fit(measure: str, found: list[dict]) -> dict | None:
    """The shared tau, its range and the typical jump, or None when no move has enough readings."""
    used = [r for r in found if len(r["d"]) >= MIN_FIT_DAYS]
    if not used:
        return None
    segments = [(r["d"], _clip(r["y"])) for r in used]
    best, jumps = shared_tau(segments)
    rng = np.random.default_rng(0)
    again = [TAUS[shared_tau([_resample(rng, d, y) for d, y in segments])[0]] for _ in range(BOOTSTRAPS)]
    low, high = np.percentile(again, [5, 95])
    n = np.array([len(d) for d, _ in segments], dtype=float)
    return {"tau": float(TAUS[best]), "low": float(low), "high": float(high),
            "typical": typical_jump(measure, jumps, n, np.array([r["shift"] for r in used])), "moves": len(used)}


def honest(found: list[dict], tau: float, low: float, high: float) -> bool:
    return sum(map(counts, found)) >= MIN_MOVES and tau < TAUS[-1] * 0.999 and high - low < tau


def left_out(measure: str, found: list[dict]) -> float | None:
    """Error of the curve from the other moves over the error of no curve at all, on each move in turn."""
    ours = theirs = 0.0
    used = [r for r in found if len(r["d"]) >= MIN_FIT_DAYS]
    for i, held in enumerate(used):
        early, late = held["d"] < MIN_AFTER, held["d"] >= MIN_AFTER
        others = used[:i] + used[i + 1:]
        if not others or not early.any() or late.sum() < USUAL_DAYS:
            continue
        segments = [(r["d"], _clip(r["y"])) for r in others]
        best, jumps = shared_tau(segments)
        typical = typical_jump(measure, jumps, np.array([len(d) for d, _ in segments], dtype=float),
                               np.array([r["shift"] for r in others]))
        usual = float(np.mean(_clip(held["y"][late])))
        curve = usual + jump_for(measure, typical, held["shift"]) * np.exp(-held["d"][early] / TAUS[best])
        ours += float(np.abs(held["y"][early] - curve).sum())
        theirs += float(np.abs(held["y"][early] - usual).sum())
    return ours / theirs if theirs > 0 else None


def train(frames, out_dir) -> TrainResult:
    """Score by leaving moves out, then fit each measure's shared tau on every move."""
    days, moves = frames["days"], frames["static_moves"]
    fits, ratios = {}, {}
    for measure in MEASURES:
        found = readings(days, moves, measure)
        one = fit(measure, found)
        if one is None:
            continue
        fits[measure] = one
        ratio = left_out(measure, found)
        if ratio is not None:
            ratios[measure] = ratio
    if not fits:
        raise ValueError("No move has enough days to fit")
    np.savez(out_dir / ARTEFACT, measure=np.array(list(fits), dtype=str),
             **{k: np.array([f[k] for f in fits.values()]) for k in ("tau", "low", "high", "typical")})
    scores = {METRIC: float(np.mean(list(ratios.values())))} if ratios else {}
    return TrainResult(scores, {METRIC: 1.0} if ratios else {}, ARTEFACT,
                       {**PARAMS, "moves": len(moves), "tau": {m: round(f["tau"], 2) for m, f in fits.items()},
                        "ratios": {m: round(v, 3) for m, v in ratios.items()}},
                       days_used=len(days), features_used=len(fits))


def simple(frames) -> list[dict]:
    """The plain day-by-day values after each move, with the usual level where enough later days exist."""
    days, moves = frames["days"], frames["static_moves"]
    rows = []
    for measure in MEASURES:
        for r in readings(days, moves, measure):
            points = [None] * r["after"]
            for d, y in zip(r["d"], r["y"]):
                points[int(d)] = round(float(y), 3)
            late = r["y"][r["d"] >= MIN_AFTER]
            rows.append({"move_date": r["date"], "measure": measure, "points_json": json.dumps(points),
                         "usual": float(np.median(late)) if len(late) >= USUAL_DAYS else None, "jump": None,
                         "tau_days": None, "tau_low": None, "tau_high": None, "n_days": len(r["d"]),
                         "counts": int(counts(r)), "shift_hours": r["shift"]})
    return rows


def predict(artefact, frames) -> list[dict]:
    """simple()'s rows, with a fitted curve added for each measure that may give a number of days."""
    rows = simple(frames)
    days, moves = frames["days"], frames["static_moves"]
    with np.load(artefact, allow_pickle=False) as saved:
        fits = {str(m): (float(t), float(lo), float(hi), float(j)) for m, t, lo, hi, j in
                zip(saved["measure"], saved["tau"], saved["low"], saved["high"], saved["typical"])}
    for measure, (tau, low, high, typical) in fits.items():
        found = {r["date"]: r for r in readings(days, moves, measure)}
        if not honest(list(found.values()), tau, low, high):
            continue
        for row in rows:
            r = found.get(row["move_date"])
            if row["measure"] != measure or r is None or not len(r["d"]):
                continue
            y, x = _clip(r["y"]), np.exp(-r["d"] / tau)
            own = float(_solve(r["d"], y, np.array([tau]))[0][0])
            jump = pulled(own, len(y), jump_for(measure, typical, r["shift"]))
            row.update(usual=float(np.mean(y - jump * x)), jump=jump, tau_days=tau, tau_low=low, tau_high=high)
    return rows


def score(predicted, actual) -> dict:
    """Curves are judged by leaving moves out in train(); there are no daily predictions to score."""
    return {}
