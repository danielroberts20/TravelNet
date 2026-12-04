"""
ml/correlations/stats.py
~~~~~~~~~~~~~~~~~~~~~~~~
Pairwise correlations between catalogue features, in three views and at two lags, with honest uncertainty.

    Views     raw             the values as they are
              within_country  each country's mean removed (from ranks for Spearman, from values for Pearson)
              day_to_day      each value minus its centred rolling median within the same country stay
    Lags      0               x and y on the same day
              1               x on day d against y on day d+1 (exact calendar day; a missing day breaks the pair)

Spearman rho is the headline (average ranks for ties); Pearson r is stored alongside. Uncertainty:
    n_eff     Bretherton et al. (1999): n * (1 - r1x*r1y) / (1 + r1x*r1y), clipped to [4, n], where r1 is each
              series' lag-1 autocorrelation over consecutive calendar days
    CI, p     Fisher z with the Bonett-Wright standard error for Spearman: sqrt(1 + rho^2/2) / sqrt(n_eff - 3)
    q         Benjamini-Hochberg within each (view, lag), leaving out pairs related by construction
    split     the pair's days split at the middle date; both halves (>= 15 days each) must agree in sign
    robust    day-to-day q below the threshold, the same sign in the within-country view, and the split check passes

Pure numpy/pandas: no database access, so the same function can later run on another machine.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Optional

import numpy as np
import pandas as pd

from ml.correlations.catalogue import is_structural
from ml.correlations.features import FeatureTable, day_to_day

VIEWS = ("day_to_day", "within_country", "raw")
LAGS = (0, 1)
MIN_HALF_DAYS = 15
MIN_AUTOCORR_PAIRS = 10


@dataclass
class CorrelationResult:
    rows: list[dict]
    deviation: pd.DataFrame
    baseline: pd.DataFrame


# ── primitives ────────────────────────────────────────────────────────────────

def rankdata(a: np.ndarray) -> np.ndarray:
    """Average ranks (1-based), ties share the mean of their positions."""
    a = np.asarray(a, dtype=float)
    sorter = np.argsort(a, kind="mergesort")
    inv = np.empty(len(a), dtype=np.intp)
    inv[sorter] = np.arange(len(a))
    s = a[sorter]
    obs = np.empty(len(s), dtype=bool)
    obs[:1] = True
    np.not_equal(s[1:], s[:-1], out=obs[1:])
    dense = obs.cumsum()[inv]
    count = np.append(np.flatnonzero(obs), len(obs))
    return 0.5 * (count[dense] + count[dense - 1] + 1)


def pearson(a: np.ndarray, b: np.ndarray) -> Optional[float]:
    if len(a) < 3:
        return None
    a = a - a.sum() / len(a)
    b = b - b.sum() / len(b)
    da, db = math.sqrt(float(a @ a)), math.sqrt(float(b @ b))
    if da < 1e-12 or db < 1e-12:
        return None
    return float(max(-1.0, min(1.0, (a @ b) / (da * db))))


def lag1_autocorr(x: np.ndarray) -> float:
    """Correlation of a calendar-indexed series with itself one day later, over pairs where both days are present."""
    a, b = x[:-1], x[1:]
    m = ~np.isnan(a) & ~np.isnan(b)
    if m.sum() < MIN_AUTOCORR_PAIRS:
        return 0.0
    r = pearson(a[m], b[m])
    return 0.0 if r is None else r


def effective_n(n: int, r1x: float, r1y: float) -> float:
    prod = r1x * r1y
    if prod <= -1:
        return float(n)
    return float(min(n, max(4.0, n * (1 - prod) / (1 + prod))))


def spearman_ci_p(rho: float, n_eff: float) -> tuple[float, float, float]:
    r = max(-0.999999, min(0.999999, rho))
    z = math.atanh(r)
    se = math.sqrt(1 + r * r / 2) / math.sqrt(n_eff - 3)
    p = math.erfc(abs(z) / se / math.sqrt(2))
    return math.tanh(z - 1.959964 * se), math.tanh(z + 1.959964 * se), p


def benjamini_hochberg(pvals: list[float]) -> list[float]:
    m = len(pvals)
    if m == 0:
        return []
    order = np.argsort(pvals)
    ranked = np.asarray(pvals, dtype=float)[order] * m / np.arange(1, m + 1)
    q_sorted = np.minimum.accumulate(ranked[::-1])[::-1].clip(max=1.0)
    q = np.empty(m)
    q[order] = q_sorted
    return q.tolist()


def demean_by_group(x: np.ndarray, groups: np.ndarray) -> np.ndarray:
    """Subtract each group's mean. groups are non-negative integer codes."""
    sums = np.bincount(groups, weights=x)
    counts = np.bincount(groups)
    return x - sums[groups] / counts[groups]


def _rho_r(a: np.ndarray, b: np.ndarray, ga, gb, within: bool) -> tuple[Optional[float], Optional[float]]:
    ra, rb = rankdata(a), rankdata(b)
    if within:
        ra, rb = demean_by_group(ra, ga), demean_by_group(rb, gb)
        a, b = demean_by_group(a, ga), demean_by_group(b, gb)
    return pearson(ra, rb), pearson(a, b)


# ── one pair ──────────────────────────────────────────────────────────────────

def pair_stats(a: np.ndarray, b: np.ndarray, ga: np.ndarray, gb: np.ndarray, *, within: bool, min_pairs: int) -> dict:
    """a and b are calendar-aligned (b already shifted by the lag); ga/gb are integer country codes (-1 = unknown)."""
    m = ~np.isnan(a) & ~np.isnan(b)
    if within:
        m &= (ga >= 0) & (gb >= 0)
    n = int(m.sum())
    row = {"n": n, "n_eff": None, "spearman_rho": None, "pearson_r": None, "ci_low": None, "ci_high": None,
           "p_value": None, "split_half_ok": None}
    if n < min_pairs:
        return row
    rho, r = _rho_r(a[m], b[m], ga[m], gb[m], within)
    row["pearson_r"] = r
    if rho is None:
        return row
    ne = effective_n(n, lag1_autocorr(np.where(m, a, np.nan)), lag1_autocorr(np.where(m, b, np.nan)))
    lo, hi, p = spearman_ci_p(rho, ne)
    row.update(spearman_rho=rho, n_eff=ne, ci_low=lo, ci_high=hi, p_value=p)

    idx = np.nonzero(m)[0]
    half = n // 2
    if half >= MIN_HALF_DAYS and n - half >= MIN_HALF_DAYS:
        r1, _ = _rho_r(a[idx[:half]], b[idx[:half]], ga[idx[:half]], gb[idx[:half]], within)
        r2, _ = _rho_r(a[idx[half:]], b[idx[half:]], ga[idx[half:]], gb[idx[half:]], within)
        if r1 is not None and r2 is not None:
            row["split_half_ok"] = int(r1 * r2 > 0)
    return row


# ── everything ────────────────────────────────────────────────────────────────

def compute_correlations(table: FeatureTable, *, min_pairs: int, fdr_q: float, baseline_days: int,
                         baseline_min_days: int) -> CorrelationResult:
    keys = [f.key for f in table.features]
    deviation, baseline = day_to_day(table.values, table.country, baseline_days, baseline_min_days)
    country = pd.factorize(table.country, use_na_sentinel=True)[0]       # -1 where unknown
    series = {"raw": table.values, "within_country": table.values, "day_to_day": deviation}

    rows: list[dict] = []
    for view in VIEWS:
        arr = {k: series[view][k].to_numpy(dtype=float) for k in keys}
        within = view == "within_country"
        for lag in LAGS:
            n_days = len(table.values.index)
            for i, x in enumerate(keys):
                for j, y in enumerate(keys):
                    if lag == 0 and j <= i:
                        continue
                    a = arr[x][: n_days - lag] if lag else arr[x]
                    b = arr[y][lag:]
                    ga = country[: n_days - lag] if lag else country
                    gb = country[lag:]
                    row = pair_stats(a, b, ga, gb, within=within, min_pairs=min_pairs)
                    row.update(view=view, lag=lag, feature_x=x, feature_y=y,
                               structural=int(is_structural(x, y, lag)), q_value=None, robust=0)
                    rows.append(row)

    for view in VIEWS:
        for lag in LAGS:
            family = [r for r in rows if r["view"] == view and r["lag"] == lag
                      and r["p_value"] is not None and not r["structural"]]
            for r, q in zip(family, benjamini_hochberg([r["p_value"] for r in family])):
                r["q_value"] = q

    within_rho = {(r["lag"], r["feature_x"], r["feature_y"]): r["spearman_rho"]
                  for r in rows if r["view"] == "within_country"}
    for r in rows:
        if r["view"] != "day_to_day" or r["q_value"] is None or r["q_value"] >= fdr_q:
            continue
        w = within_rho.get((r["lag"], r["feature_x"], r["feature_y"]))
        if w is not None and w * r["spearman_rho"] > 0 and r["split_half_ok"] == 1:
            r["robust"] = 1
    return CorrelationResult(rows, deviation, baseline)
