"""Feature correlations: the statistics, the feature rules and planted signals (ml/correlations/)."""

import math
import sqlite3
from datetime import date, datetime, timedelta, timezone
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest

from ml.correlations import catalogue as cat
from ml.correlations.catalogue import Feature, is_structural
from ml.correlations.features import build_feature_table, day_to_day, load_inputs
from ml.correlations.stats import (
    benjamini_hochberg, compute_correlations, effective_n, lag1_autocorr, pearson, rankdata, spearman_ci_p,
)

X = Feature("x", "X", "", "f1", "always")
Y = Feature("y", "Y", "", "f2", "always")
PARAMS = dict(min_pairs=30, fdr_q=0.05, baseline_days=29, baseline_min_days=10)


def make_days(n, start=date(2026, 7, 1), step=1, country=lambda i: "au", **cols):
    """n synthetic daily_summary rows; every completeness flag set; cols maps column → function(i)."""
    days = []
    for i in range(n):
        d = start + timedelta(days=i * step)
        s = datetime(d.year, d.month, d.day, tzinfo=timezone.utc)
        row = {"date": d.isoformat(), "utc_start": s.strftime("%Y-%m-%dT%H:%M:%SZ"),
               "utc_end": (s + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ"), "country_code": country(i),
               "health_complete": 1, "location_complete": 1, "spend_complete": 1, "weather_complete": 1,
               "was_in_transit": 0, "transaction_count": 1}
        row.update({k: f(i) for k, f in cols.items()})
        days.append(row)
    return days


def rows_for(result, view, lag, x="x", y="y"):
    return next(r for r in result.rows if r["view"] == view and r["lag"] == lag
                and r["feature_x"] == x and r["feature_y"] == y)


def run(days, features=(X, Y), gaps=(), **kw):
    table = build_feature_table(days, list(gaps), exclude_transit=True, min_valid_days=30, catalogue=list(features))
    return table, compute_correlations(table, **{**PARAMS, **kw})


# ── primitives ────────────────────────────────────────────────────────────────

def test_rankdata_matches_pandas_average_ranks_with_ties():
    a = np.array([3, 1, 4, 1, 5, 9, 2, 6, 5, 3, 5], dtype=float)
    assert np.allclose(rankdata(a), pd.Series(a).rank(method="average").to_numpy())


def test_spearman_and_pearson_match_pandas():
    rng = np.random.default_rng(1)
    a = rng.integers(0, 8, 200).astype(float)            # plenty of ties
    b = a + rng.normal(0, 3, 200)
    assert pearson(rankdata(a), rankdata(b)) == pytest.approx(pd.Series(a).corr(pd.Series(b), method="spearman"))
    assert pearson(a, b) == pytest.approx(pd.Series(a).corr(pd.Series(b)))


def test_pearson_of_a_constant_is_none():
    assert pearson(np.ones(10), np.arange(10.0)) is None


def test_effective_n_formula_and_clipping():
    assert effective_n(100, 0.5, 0.5) == pytest.approx(100 * 0.75 / 1.25)
    assert effective_n(100, 0.999, 0.999) == 4.0                        # floor
    assert effective_n(100, 0.5, -0.5) == 100.0                         # never above n
    assert effective_n(50, 0.0, 0.9) == 50.0


def test_lag1_autocorrelation_needs_enough_consecutive_days():
    assert lag1_autocorr(np.array([1.0, np.nan, 2.0, np.nan, 3.0])) == 0.0
    ar = np.cumsum(np.random.default_rng(2).normal(size=200))             # a random walk is strongly persistent
    assert lag1_autocorr(ar) > 0.8


def test_spearman_confidence_interval_and_p_value():
    lo, hi, p = spearman_ci_p(0.33, 136)
    assert (round(lo, 2), round(hi, 2)) == (0.17, 0.48)
    se = math.sqrt(1 + 0.33 ** 2 / 2) / math.sqrt(133)
    assert p == pytest.approx(math.erfc(math.atanh(0.33) / se / math.sqrt(2)))
    assert spearman_ci_p(0.0, 100)[2] == pytest.approx(1.0)


def test_benjamini_hochberg_known_example():
    assert benjamini_hochberg([0.01, 0.04, 0.03, 0.005]) == pytest.approx([0.02, 0.04, 0.04, 0.02])
    assert benjamini_hochberg([0.9, 0.95]) == pytest.approx([0.95, 0.95])
    assert benjamini_hochberg([]) == []


# ── planted signals ───────────────────────────────────────────────────────────

def test_a_country_only_confound_shows_raw_and_vanishes_day_to_day():
    rng = np.random.default_rng(3)
    nx, ny = rng.normal(size=160), rng.normal(size=160)
    level = lambda i: 0.0 if i < 80 else 5.0
    days = make_days(160, country=lambda i: "au" if i < 80 else "us",
                     x=lambda i: level(i) + nx[i], y=lambda i: level(i) + ny[i])
    _, res = run(days)
    raw, within, d2d = (rows_for(res, v, 0) for v in ("raw", "within_country", "day_to_day"))
    assert raw["spearman_rho"] > 0.6 and raw["q_value"] < 0.05
    assert abs(within["spearman_rho"]) < 0.2 and within["q_value"] > 0.05
    assert abs(d2d["spearman_rho"]) < 0.2 and d2d["q_value"] > 0.05 and d2d["robust"] == 0


def test_a_real_same_day_link_is_robust():
    rng = np.random.default_rng(4)
    nx, ny = rng.normal(size=160), rng.normal(size=160)
    days = make_days(160, x=lambda i: nx[i], y=lambda i: nx[i] + 0.5 * ny[i])
    _, res = run(days)
    d2d = rows_for(res, "day_to_day", 0)
    assert d2d["spearman_rho"] > 0.7 and d2d["q_value"] < 0.05 and d2d["split_half_ok"] == 1 and d2d["robust"] == 1
    assert d2d["ci_low"] < d2d["spearman_rho"] < d2d["ci_high"]


def test_a_next_day_link_shows_only_at_lag_one():
    rng = np.random.default_rng(5)
    nx, ny = rng.normal(size=161), rng.normal(size=161)
    days = make_days(160, x=lambda i: nx[i], y=lambda i: (nx[i - 1] if i else 0.0) + 0.3 * ny[i])
    _, res = run(days)
    assert rows_for(res, "raw", 1)["spearman_rho"] > 0.8
    assert abs(rows_for(res, "raw", 0)["spearman_rho"]) < 0.25


def test_lag_pairs_by_calendar_day_not_by_row():
    rng = np.random.default_rng(6)
    nx = rng.normal(size=100)
    # Every other calendar day only: consecutive rows are two days apart, so there is no next-day pair at all.
    days = make_days(100, step=2, x=lambda i: nx[i], y=lambda i: nx[i - 1] if i else 0.0)
    _, res = run(days)
    lag1 = rows_for(res, "raw", 1)
    assert lag1["n"] == 0 and lag1["spearman_rho"] is None


def test_too_few_shared_days_gives_counts_but_no_statistics():
    rng = np.random.default_rng(7)
    nx, ny = rng.normal(size=60), rng.normal(size=60)
    days = make_days(60, x=lambda i: nx[i], y=lambda i: ny[i] if i < 25 else None)
    table, res = run(days)
    assert "y" in table.excluded                    # 25 valid days < 30: the feature is left out with a reason
    assert table.excluded["y"].startswith("only 25 valid days")


def test_pair_below_minimum_is_stored_without_statistics():
    rng = np.random.default_rng(8)
    nx, ny = rng.normal(size=80), rng.normal(size=80)
    # Each feature has 40 valid days but they overlap on only 20.
    days = make_days(80, x=lambda i: nx[i] if i < 40 else None, y=lambda i: ny[i] if i >= 20 and i < 60 else None)
    _, res = run(days)
    r = rows_for(res, "raw", 0)
    assert r["n"] == 20 and r["spearman_rho"] is None and r["q_value"] is None


def test_structural_pairs_are_left_out_of_the_fdr_family_and_never_robust():
    rng = np.random.default_rng(9)
    s = rng.normal(size=160)
    steps = Feature("steps", "Steps", "", "activity", "always")
    dist = Feature("distance_km", "Distance", "", "activity", "always")
    days = make_days(160, steps=lambda i: s[i], distance_km=lambda i: s[i] + 0.01 * i % 1)
    _, res = run(days, features=(steps, dist))
    r = rows_for(res, "day_to_day", 0, "steps", "distance_km")
    assert r["structural"] == 1 and r["q_value"] is None and r["robust"] == 0 and r["spearman_rho"] > 0.9
    assert rows_for(res, "raw", 1, "steps", "steps")["structural"] == 1     # persistence at lag 1


def test_is_structural():
    assert is_structural("ctl", "tsb", 0) and is_structural("tsb", "ctl", 0)
    assert not is_structural("ctl", "tsb", 1) and is_structural("ctl", "ctl", 1)
    assert not is_structural("steps", "avg_hrv_ms", 0)


# ── feature rules ─────────────────────────────────────────────────────────────

def _one(days, key, gaps=()):
    f = cat.BY_KEY[key]
    t = build_feature_table(days, list(gaps), exclude_transit=True, min_valid_days=1, catalogue=[f], min_distinct=1)
    return t.values[key].tolist() if key in t.values else t.excluded


def test_health_values_wait_for_the_window_to_close():
    days = make_days(6, steps=lambda i: 1000.0 * (i + 1), health_complete=lambda i: int(i < 5))
    assert _one(days, "steps")[:5] == [1000.0, 2000.0, 3000.0, 4000.0, 5000.0]
    assert math.isnan(_one(days, "steps")[5])


def test_a_gap_blocks_only_its_own_group():
    days = make_days(6, steps=lambda i: 100.0 * (i + 1), sleep_hours=lambda i: 6.0 + i)
    gap = {"group_key": "sleep", "window_start": days[2]["utc_start"], "window_end": days[3]["utc_start"]}
    sleep = _one(days, "sleep_hours", [gap])
    assert math.isnan(sleep[2]) and not math.isnan(sleep[3])            # end is exclusive
    assert not any(math.isnan(v) for v in _one(days, "steps", [gap]))
    ongoing = {"group_key": "activity_totals", "window_start": days[4]["utc_start"], "window_end": None}
    steps = _one(days, "steps", [ongoing])
    assert all(math.isnan(v) for v in steps[4:]) and not math.isnan(steps[3])


def test_only_unresolved_gaps_are_loaded():
    c = sqlite3.connect(":memory:")
    c.executescript("""
        CREATE TABLE daily_summary (date TEXT);
        CREATE TABLE health_gap_events (group_key TEXT, window_start TEXT, window_end TEXT, status TEXT);
        INSERT INTO health_gap_events VALUES ('sleep','a','b','open'), ('sleep','a','b','confirmed'),
                                             ('sleep','a','b','resolved'), ('sleep','a','b','unrecoverable');
    """)
    assert len(load_inputs(c)[1]) == 2


def test_no_gap_table_means_no_gaps():
    c = sqlite3.connect(":memory:")
    c.execute("CREATE TABLE daily_summary (date TEXT)")
    assert load_inputs(c) == ([], [])


def test_no_workout_counts_as_zero_only_on_valid_days():
    days = make_days(3, workout_tss=lambda i: None, health_complete=lambda i: int(i < 2))
    v = _one(days, "workout_tss")
    assert v[:2] == [0.0, 0.0] and math.isnan(v[2])


def test_no_spending_counts_as_zero_only_when_there_were_no_transactions():
    days = make_days(3, spend_normalised=lambda i: None, transaction_count=lambda i: (0, 2, 0)[i],
                     spend_complete=lambda i: int(i < 2))
    v = _one(days, "spend_normalised")
    assert v[0] == 0.0 and math.isnan(v[1]) and math.isnan(v[2])


def test_transit_days_are_left_out():
    days = make_days(4, photo_count=lambda i: float(i), was_in_transit=lambda i: int(i == 1))
    t = build_feature_table(days, [], exclude_transit=True, min_valid_days=1, catalogue=[cat.BY_KEY["photo_count"]], min_distinct=1)
    assert math.isnan(t.values["photo_count"].iloc[1]) and t.transit_days_excluded == 1
    t = build_feature_table(days, [], exclude_transit=False, min_valid_days=1, catalogue=[cat.BY_KEY["photo_count"]], min_distinct=1)
    assert t.values["photo_count"].iloc[1] == 1.0


def test_features_are_left_out_with_a_reason():
    days = make_days(40, x=lambda i: float(i % 3), y=lambda i: float(i))
    z = Feature("z", "Z", "", "f3", "always")
    t = build_feature_table(days, [], exclude_transit=True, min_valid_days=30, catalogue=[X, Y, z])
    assert [f.key for f in t.features] == ["y"]
    assert "distinct" in t.excluded["x"] and "missing" in t.excluded["z"]


def test_day_to_day_baseline_resets_at_a_country_change():
    idx = pd.date_range("2026-07-01", periods=80, freq="D")
    values = pd.DataFrame({"x": [10.0] * 40 + [20.0] * 40}, index=idx)
    country = pd.Series(["au"] * 40 + ["us"] * 40, index=idx, dtype=object)
    dev, base = day_to_day(values, country, 29, 10)
    assert base["x"].iloc[40] == 20.0 and base["x"].iloc[39] == 10.0
    assert (dev["x"].dropna() == 0).all()


def test_short_stays_get_no_day_to_day_value():
    idx = pd.date_range("2026-07-01", periods=46, freq="D")
    values = pd.DataFrame({"x": np.arange(46.0)}, index=idx)
    country = pd.Series(["au"] * 20 + ["fj"] * 3 + ["us"] * 23, index=idx, dtype=object)
    dev, _ = day_to_day(values, country, 29, 10)
    assert dev["x"].iloc[20:23].isna().all() and dev["x"].iloc[:20].notna().all()


# ── the catalogue itself ──────────────────────────────────────────────────────

def test_catalogue_is_well_formed():
    keys = [f.key for f in cat.CATALOGUE]
    assert len(keys) == len(set(keys))
    assert {f.family for f in cat.CATALOGUE} <= set(cat.FAMILIES)
    assert set(cat.EXCLUDED).isdisjoint(keys)
    for f in cat.CATALOGUE:
        assert f.gate in ("always", "health", "location", "spend", "weather") or f.gate in (
            "health:sleep", "health:watch_vitals", "health:activity_totals")
    for pair in cat.STRUCTURAL_PAIRS:
        assert pair <= set(keys)


def test_gap_groups_exist_in_the_health_gap_config():
    from health_gaps import config as gap_config
    groups = {cfg.group for cfg in gap_config.METRIC_CONFIG.values() if cfg.group} | {gap_config.SLEEP}
    for f in cat.CATALOGUE:
        if f.gate.startswith("health:"):
            assert f.gate.split(":", 1)[1] in groups


def test_every_catalogue_column_exists_in_daily_summary(tmp_path):
    from database.summary.table import table as summary_table
    from database.weather.table import table as weather_table  # adds the weather columns to daily_summary
    with patch("database.connection.DB_FILE", tmp_path / "t.db"):
        summary_table.init()
        weather_table.init()
    c = sqlite3.connect(tmp_path / "t.db")
    cols = {r[1] for r in c.execute("PRAGMA table_info(daily_summary)")}
    needed = {f.key for f in cat.CATALOGUE} | set(cat.EXCLUDED) | {
        "date", "utc_start", "utc_end", "country_code", "was_in_transit", "transaction_count",
        "health_complete", "location_complete", "spend_complete", "weather_complete"}
    assert needed - cols == set()
