"""
ml/baselines.py
~~~~~~~~~~~~~~~
Per-country and per-period-kind baselines (step 7c of the long-term refactor; plans/LONG_TERM_ML.md).

A baseline answers "what is normal for this metric here?": a median and a spread (scaled MAD, comparable to a standard
deviation) over the latest BASELINE_WINDOW_DAYS valid days of a scope. Three scopes are stored in `ml_baselines`:

  kind     every day of one kind of period ("travel", "home"): the shared layer a new place falls back on;
  country  every day in one country;
  phase    every day of one trip phase in one country (key "country|phase"; transit days are left out).

A country with few days is not trusted on its own: blend_baseline() mixes it with the travel baseline in proportion
to how many days it has, reaching full weight at COUNTRY_FULL_WEIGHT_DAYS. A phase is
mixed into that in the same way, reaching full weight at PHASE_FULL_WEIGHT_DAYS. The rows are derived: the correlations flow
rebuilds them in the same transaction as its run, so a failed run leaves the previous baselines untouched.
"""
from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Optional

import numpy as np
import pandas as pd

BASELINE_WINDOW_DAYS = 90
MIN_DAYS = 5                      # fewer valid days than this gives no baseline at all
COUNTRY_FULL_WEIGHT_DAYS = 21     # a country counts fully from here (the plan says 14 to 30)
PHASE_FULL_WEIGHT_DAYS = 21
MAD_SCALE = 1.4826
SCOPES = ("kind", "country", "phase")


@dataclass(frozen=True)
class Baseline:
    median: float
    spread: float
    n: int
    source: str          # "phase", "country", "kind", or "blend"
    weight: float        # share of the narrowest scope used (phase, else country); 0.0 = kind only


def _stats(series: pd.Series) -> Optional[tuple[float, float, int, str, str]]:
    s = series.dropna()
    if len(s) < MIN_DAYS:
        return None
    s = s.sort_index().tail(BASELINE_WINDOW_DAYS)
    med = float(np.median(s.values))
    spread = float(np.median(np.abs(s.values - med)) * MAD_SCALE)
    return med, spread, len(s), s.index[0].strftime("%Y-%m-%d"), s.index[-1].strftime("%Y-%m-%d")


def compute_baselines(values: pd.DataFrame, country: pd.Series, kind: pd.Series, computed_at: Optional[str] = None,
                      phase: Optional[pd.Series] = None) -> list[tuple]:
    """Rows for ml_baselines: (scope, scope_key, feature, window_days, median, spread, n, first_date, last_date, computed_at).

    `values` is the cleaned feature table (index: dates); `country` and `kind` give the country code and period kind of
    each date (NaN or None where unknown: those days are left out of that scope), and `phase` its trip phase.
    """
    now = computed_at or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    rows: list[tuple] = []
    if values.empty:
        return rows
    scopes = [("kind", kind), ("country", country)]
    if phase is not None:
        both = [f"{c}|{p}" if isinstance(c, str) and c and isinstance(p, str) and p != "transit" else None
                for c, p in zip(country.reindex(values.index), phase.reindex(values.index))]
        scopes.append(("phase", pd.Series(both, index=values.index, dtype=object)))
    for scope, labels in scopes:
        labels = labels.reindex(values.index)
        for key in sorted({k for k in labels.dropna().unique() if isinstance(k, str) and k}):
            mask = (labels == key).values
            for feature in values.columns:
                st = _stats(values.loc[mask, feature])
                if st:
                    rows.append((scope, key, feature, BASELINE_WINDOW_DAYS, st[0], st[1], st[2], st[3], st[4], now))
    return rows


def _mix(narrow: tuple[float, float, int], wide: Optional[Baseline], full_days: int, source: str) -> Baseline:
    """A narrow baseline, trusted in proportion to its days, over the wider one. Alone when there is no wider one."""
    w = min(1.0, narrow[2] / full_days)
    if wide is None:
        return Baseline(narrow[0], narrow[1], narrow[2], source, 1.0)
    if w >= 1.0:
        return Baseline(narrow[0], narrow[1], narrow[2], source, 1.0)
    return Baseline(w * narrow[0] + (1 - w) * wide.median, w * narrow[1] + (1 - w) * wide.spread, narrow[2], "blend",
                    round(w, 3))


def blend_baseline(country: Optional[tuple[float, float, int]], kind: Optional[tuple[float, float, int]],
                   phase: Optional[tuple[float, float, int]] = None) -> Optional[Baseline]:
    """Blend a phase baseline into its country into its kind, each (median, spread, n). Any may be missing."""
    out = Baseline(kind[0], kind[1], kind[2], "kind", 0.0) if kind else None
    if country:
        out = _mix(country, out, COUNTRY_FULL_WEIGHT_DAYS, "country")
    if phase:
        out = _mix(phase, out, PHASE_FULL_WEIGHT_DAYS, "phase")
    return out


def load_baseline(conn: sqlite3.Connection, feature: str, country_code: Optional[str], kind: str = "travel",
                  phase: Optional[str] = None) -> Optional[Baseline]:
    """The blended baseline of a feature for a country and phase (wider scopes alone where unknown). Never raises."""
    try:
        def one(scope: str, key: Optional[str]):
            if not key:
                return None
            r = conn.execute("SELECT median, spread, n FROM ml_baselines WHERE scope = ? AND scope_key = ? AND feature = ?",
                             (scope, key, feature)).fetchone()
            return (r[0], r[1], r[2]) if r and r[0] is not None else None
        return blend_baseline(one("country", country_code), one("kind", kind),
                              one("phase", f"{country_code}|{phase}" if country_code and phase else None))
    except sqlite3.Error:
        return None
