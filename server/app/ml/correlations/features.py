"""
ml/correlations/features.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~
Turn daily_summary rows (plus unresolved health gaps) into a clean feature table: one row per calendar day from the
first to the last date, one column per catalogue feature, NaN wherever the value is missing or not yet trustworthy.

Pure functions over plain Python rows so they can be tested without a database; load_inputs() is the only part that
touches SQLite (read-only).
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass, field
from typing import Iterable, Optional

import numpy as np
import pandas as pd

from ml.correlations.catalogue import CATALOGUE, Feature

UNRESOLVED_GAP_STATUSES = ("open", "confirmed")
MIN_DISTINCT_VALUES = 5


@dataclass
class FeatureTable:
    values: pd.DataFrame                      # index: calendar dates (datetime64), columns: feature keys
    country: pd.Series                        # country code per date (NaN where there is no daily_summary row)
    features: list[Feature]                   # features kept, in catalogue order
    excluded: dict[str, str] = field(default_factory=dict)   # feature key → reason it was left out of this run
    days_in_range: int = 0
    transit_days_excluded: int = 0
    period_id: Optional[pd.Series] = None     # period id per date (NaN where unknown)


def load_inputs(conn: sqlite3.Connection) -> tuple[list[dict], list[dict]]:
    """Read daily_summary and the unresolved health gaps. Read-only."""
    conn.row_factory = sqlite3.Row
    days = [dict(r) for r in conn.execute("SELECT * FROM daily_summary ORDER BY date")]
    has_gaps = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='health_gap_events'").fetchone()
    gaps = []
    if has_gaps:
        gaps = [dict(r) for r in conn.execute(
            "SELECT group_key, window_start, window_end FROM health_gap_events WHERE status IN (?, ?)",
            UNRESOLVED_GAP_STATUSES)]
    return days, gaps


def _gap_blocked(day: dict, gaps: Iterable[dict], group: str) -> bool:
    start, end = day.get("utc_start"), day.get("utc_end")
    if not start or not end:
        return False
    for g in gaps:
        if g["group_key"] != group:
            continue
        if g["window_start"] < end and (g["window_end"] is None or g["window_end"] > start):
            return True
    return False


def _valid(day: dict, gate: str, gaps: list[dict]) -> bool:
    if gate == "always":
        return True
    if gate == "location":
        return day.get("location_complete") == 1
    if gate == "spend":
        return day.get("spend_complete") == 1
    if gate == "weather":
        return day.get("weather_complete") == 1
    if gate == "health" or gate.startswith("health:"):
        if day.get("health_complete") != 1:
            return False
        if ":" in gate:
            return not _gap_blocked(day, gaps, gate.split(":", 1)[1])
        return True
    raise ValueError(f"unknown gate {gate!r}")


def _value(day: dict, f: Feature) -> Optional[float]:
    v = day.get(f.key)
    if v is None:
        if f.zero_fill == "always":
            return 0.0
        if f.zero_fill == "no_transactions" and (day.get("transaction_count") or 0) == 0:
            return 0.0
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def build_feature_table(days: list[dict], gaps: list[dict], *, exclude_transit: bool, min_valid_days: int,
                        catalogue: Optional[list[Feature]] = None,
                        min_distinct: int = MIN_DISTINCT_VALUES) -> FeatureTable:
    """Apply the gates, zero-fills and the transit filter; drop features with too little usable data."""
    catalogue = catalogue if catalogue is not None else CATALOGUE
    if not days:
        return FeatureTable(pd.DataFrame(), pd.Series(dtype=object), [], {f.key: "no days" for f in catalogue})

    present_cols = set().union(*(d.keys() for d in days))
    dates = pd.to_datetime([d["date"] for d in days])
    index = pd.date_range(dates.min(), dates.max(), freq="D")

    excluded: dict[str, str] = {}
    columns: dict[str, list] = {}
    transit = 0
    for f in catalogue:
        if f.key not in present_cols:
            excluded[f.key] = "column missing from daily_summary"
            continue
        col = []
        for d in days:
            if exclude_transit and d.get("was_in_transit") == 1:
                col.append(np.nan)
                continue
            v = _value(d, f) if _valid(d, f.gate, gaps) else None
            col.append(np.nan if v is None else v)
        columns[f.key] = col
    if exclude_transit:
        transit = sum(1 for d in days if d.get("was_in_transit") == 1)

    frame = pd.DataFrame(columns, index=dates, dtype=float).reindex(index)
    country = pd.Series([d.get("country_code") for d in days], index=dates, dtype=object).reindex(index)
    period_id = pd.Series([d.get("period_id") for d in days], index=dates, dtype=object).reindex(index)

    kept = []
    for f in catalogue:
        if f.key in excluded:
            continue
        s = frame[f.key].dropna()
        if len(s) < min_valid_days:
            excluded[f.key] = f"only {len(s)} valid days (needs {min_valid_days})"
        elif s.nunique() < min_distinct:
            excluded[f.key] = f"fewer than {min_distinct} distinct values"
        else:
            kept.append(f)
    frame = frame[[f.key for f in kept]]
    return FeatureTable(frame, country, kept, excluded, days_in_range=len(index), transit_days_excluded=transit,
                        period_id=period_id)


def stay_segments(country: pd.Series) -> pd.Series:
    """Number each run of consecutive days in the same country (gaps take the previous day's country)."""
    filled = country.ffill().bfill().fillna("?")
    return (filled != filled.shift()).cumsum()


def day_to_day(values: pd.DataFrame, country: pd.Series, window: int, min_days: int) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Deviation of each value from its centred rolling median within the same country stay.

    Returns (deviation, baseline). A day with fewer than min_days valid values in its window gets NaN.
    """
    seg = stay_segments(country)
    baseline = values.groupby(seg).transform(
        lambda s: s.rolling(window, center=True, min_periods=min_days).median())
    return values - baseline, baseline
