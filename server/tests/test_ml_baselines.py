"""Step 7c: per-country and per-period-kind baselines, and the period id on ml_daily_features."""
import sqlite3
from datetime import date, timedelta
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest

from ml import baselines as b


def _frame(n=40, start=date(2026, 7, 1), value=lambda i: float(i)):
    idx = pd.to_datetime([start + timedelta(days=i) for i in range(n)])
    return pd.DataFrame({"steps": [value(i) for i in range(n)]}, index=idx)


def _labels(df, f):
    return pd.Series([f(i) for i in range(len(df))], index=df.index, dtype=object)


def test_median_and_scaled_mad():
    df = _frame(11, value=lambda i: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 100][i])
    rows = b.compute_baselines(df, _labels(df, lambda i: "au"), _labels(df, lambda i: "travel"), "T")
    country = next(r for r in rows if r[0] == "country")
    assert country[:3] == ("country", "au", "steps") and country[4] == 6.0         # median
    assert country[5] == pytest.approx(3.0 * b.MAD_SCALE) and country[6] == 11     # MAD of |x-6| is 3


def test_scopes_split_by_country_and_kind():
    df = _frame(40)
    rows = b.compute_baselines(df, _labels(df, lambda i: "au" if i < 20 else "us"),
                               _labels(df, lambda i: "travel" if i < 30 else "home"), "T")
    got = {(r[0], r[1]): r[6] for r in rows}
    assert got == {("country", "au"): 20, ("country", "us"): 20, ("kind", "travel"): 30, ("kind", "home"): 10}


def test_too_few_days_gives_no_baseline_and_unknown_labels_are_skipped():
    df = _frame(8)
    rows = b.compute_baselines(df, _labels(df, lambda i: "au" if i < 3 else None),
                               _labels(df, lambda i: "travel"), "T")
    assert [(r[0], r[1]) for r in rows] == [("kind", "travel")]                     # au has 3 days (< 5)


def test_only_the_latest_window_counts():
    df = _frame(120, value=lambda i: 0.0 if i < 30 else 10.0)
    rows = b.compute_baselines(df, _labels(df, lambda i: "au"), _labels(df, lambda i: "travel"), "T")
    c = next(r for r in rows if r[0] == "country")
    assert c[4] == 10.0 and c[6] == b.BASELINE_WINDOW_DAYS and c[3] == b.BASELINE_WINDOW_DAYS


def test_blend_weights_follow_sample_size():
    kind = (100.0, 10.0, 200)
    assert b.blend_baseline(None, None) is None
    assert b.blend_baseline(None, kind).source == "kind"
    assert b.blend_baseline((50.0, 5.0, 3), None).source == "country"
    half = b.blend_baseline((50.0, 5.0, 10), kind)
    w = 10 / b.COUNTRY_FULL_WEIGHT_DAYS
    assert half.source == "blend" and half.weight == pytest.approx(round(w, 3))
    assert half.median == pytest.approx(w * 50 + (1 - w) * 100) and half.n == 10
    full = b.blend_baseline((50.0, 5.0, b.COUNTRY_FULL_WEIGHT_DAYS), kind)
    assert (full.source, full.weight, full.median) == ("country", 1.0, 50.0)


@pytest.fixture
def db(tmp_path):
    from database.ml.correlations import table as ml_table
    with patch("database.connection.DB_FILE", tmp_path / "t.db"):
        ml_table.init()
    conn = sqlite3.connect(tmp_path / "t.db")
    yield conn
    conn.close()


def test_load_baseline_blends_from_the_table(db):
    db.executemany("INSERT INTO ml_baselines VALUES (?,?,?,?,?,?,?,?,?,?)", [
        ("kind", "travel", "steps", 90, 8000.0, 1000.0, 90, "a", "b", "T"),
        ("country", "nz", "steps", 90, 12000.0, 2000.0, 7, "a", "b", "T")])
    got = b.load_baseline(db, "steps", "nz")
    assert got.source == "blend" and 8000 < got.median < 12000
    assert b.load_baseline(db, "steps", "fj").source == "kind"                      # unseen country: the travel baseline
    assert b.load_baseline(db, "steps", None).source == "kind"
    assert b.load_baseline(db, "hrv", "nz") is None


def test_load_baseline_never_raises_without_the_table():
    assert b.load_baseline(sqlite3.connect(":memory:"), "steps", "au") is None


def test_old_ml_daily_features_gains_period_id(tmp_path):
    from database.ml.correlations import table as ml_table
    path = tmp_path / "old.db"
    c = sqlite3.connect(path)
    c.execute("CREATE TABLE ml_daily_features (run_id INTEGER, date TEXT, feature TEXT, value REAL, baseline REAL, "
              "country_code TEXT, PRIMARY KEY (run_id, date, feature))")
    c.commit(); c.close()
    with patch("database.connection.DB_FILE", path):
        ml_table.init(); ml_table.init()                                            # twice: idempotent
    cols = {r[1] for r in sqlite3.connect(path).execute("PRAGMA table_info(ml_daily_features)")}
    assert "period_id" in cols


def test_schema_version_three_is_recorded():
    from database.schema_version.table import CURRENT_SCHEMA_VERSION, SCHEMA_HISTORY
    assert CURRENT_SCHEMA_VERSION == 3 and "ml_baselines" in SCHEMA_HISTORY[3]


def test_a_run_stores_period_ids_and_baselines():
    from test_ml_correlations_flow import PARAMS, _fill
    from database.health.gap_events.table import table as gaps_table
    from database.ml.correlations import table as ml_table
    from database.summary.table import table as summary_table
    from database.weather.table import table as weather_table
    from scheduled_tasks.compute_feature_correlations import run_feature_correlations
    import json, tempfile, pathlib
    with tempfile.TemporaryDirectory() as d:
        path = pathlib.Path(d) / "t.db"
        with patch("database.connection.DB_FILE", path):
            for t in (summary_table, weather_table, gaps_table, ml_table):
                t.init()
        conn = sqlite3.connect(path)
        _fill(conn)
        conn.execute("UPDATE daily_summary SET period_id = 7 WHERE date < '2026-09-01'")
        conn.commit()
        with patch("scheduled_tasks.compute_feature_correlations.list_periods",
                   return_value=[type("P", (), {"id": 7, "kind": "travel"})()]):
            summary = run_feature_correlations(conn, PARAMS)
        assert summary["baselines"] == conn.execute("SELECT COUNT(*) FROM ml_baselines").fetchone()[0] > 0
        assert conn.execute("SELECT COUNT(*) FROM ml_daily_features WHERE period_id = 7").fetchone()[0] > 0
        assert conn.execute("SELECT COUNT(*) FROM ml_daily_features WHERE period_id IS NULL").fetchone()[0] > 0
        assert conn.execute("SELECT COUNT(*) FROM ml_baselines WHERE scope='kind' AND scope_key='travel'").fetchone()[0] > 0
        notes = json.loads(conn.execute("SELECT notes FROM ml_runs").fetchone()[0])
        assert notes["periods"] == [{"id": 7, "kind": "travel", "days": notes["periods"][0]["days"]}]
        with patch("scheduled_tasks.compute_feature_correlations.list_periods",
                   return_value=[type("P", (), {"id": 7, "kind": "travel"})()]):
            run_feature_correlations(conn, PARAMS)                                  # a second run replaces, not adds
        assert conn.execute("SELECT COUNT(*) FROM ml_baselines").fetchone()[0] == summary["baselines"]
        conn.close()
