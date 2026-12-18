"""Feature correlations: tables, storing a run, retention and the flow (database/ml/correlations.py, ml/correlations/store.py,
scheduled_tasks/compute_feature_correlations.py)."""

import json
import sqlite3
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

import numpy as np
import pytest

from ml.correlations import store
from ml.correlations.catalogue import MODEL_NAME

PARAMS = {"min_pairs": 30, "fdr_q": 0.05, "baseline_days": 29, "baseline_min_days": 10,
          "exclude_transit": True, "keep_daily_runs": 7}


@pytest.fixture
def db(tmp_path):
    from database.health.gap_events.table import table as gaps_table
    from database.ml.correlations import table as ml_table
    from database.summary.table import table as summary_table
    from database.weather.table import table as weather_table
    path = tmp_path / "t.db"
    with patch("database.connection.DB_FILE", path):
        summary_table.init()
        weather_table.init()
        gaps_table.init()
        ml_table.init()
    conn = sqlite3.connect(path)    # foreign keys off: daily_summary points at tables this fixture does not create
    yield conn
    conn.close()


def _fill(conn, n=120):
    rng = np.random.default_rng(11)
    hrv = rng.normal(50, 8, n)
    for i in range(n):
        d = date(2026, 7, 1) + timedelta(days=i)
        s = datetime(d.year, d.month, d.day, tzinfo=timezone.utc)
        conn.execute("""INSERT INTO daily_summary (date, utc_start, utc_end, country_code, health_complete,
                            location_complete, spend_complete, weather_complete, was_in_transit, transaction_count,
                            steps, avg_hrv_ms, sleep_hours, photo_count, temp_avg_c)
                        VALUES (?,?,?,?,1,1,1,1,?,?,?,?,?,?,?)""",
                     (d.isoformat(), s.strftime("%Y-%m-%dT%H:%M:%SZ"),
                      (s + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ"), "au" if i < 60 else "us",
                      int(i == 5), 1, float(rng.integers(3000, 15000)), float(hrv[i]),
                      float(6 + (hrv[i] - 50) / 10 + rng.normal(0, 0.3)), float(rng.integers(0, 30)),
                      float(15 + rng.normal(0, 4))))
    conn.commit()


def test_tables_are_created(db):
    names = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert {"ml_runs", "ml_daily_features", "ml_feature_correlations", "ml_baselines"} <= names


def test_a_run_writes_correlations_and_features(db):
    from scheduled_tasks.compute_feature_correlations import run_feature_correlations
    _fill(db)
    summary = run_feature_correlations(db, PARAMS)
    run = db.execute("SELECT status, model, version, days_used, features_used, params_json, notes FROM ml_runs").fetchone()
    assert run[0] == "success" and run[1] == MODEL_NAME and run[3] == 120 and run[4] == 5
    assert json.loads(run[5]) == PARAMS
    notes = json.loads(run[6])
    assert notes["transit_days_excluded"] == 1 and "avg_valence" in notes["excluded_this_run"]
    assert [f["key"] for f in notes["features"]] == ["steps", "avg_hrv_ms", "sleep_hours", "temp_avg_c", "photo_count"]
    assert notes["features"][0] == {"key": "steps", "label": "Steps", "unit": "steps", "family": "activity",
                                    "calendar_proxy": False, "valid_days": 119}
    k = 5
    expected = 3 * (k * (k - 1) // 2 + k * k)                  # three views × (same-day pairs + next-day ordered pairs)
    assert db.execute("SELECT COUNT(*) FROM ml_feature_correlations").fetchone()[0] == expected == summary["pairs"]
    hrv_sleep = db.execute("""SELECT spearman_rho, robust FROM ml_feature_correlations WHERE view='day_to_day' AND lag=0
                              AND feature_x='avg_hrv_ms' AND feature_y='sleep_hours'""").fetchone()
    assert hrv_sleep[0] > 0.5 and hrv_sleep[1] == 1
    assert db.execute("SELECT country_code FROM ml_daily_features WHERE date = '2026-09-15' LIMIT 1").fetchone()[0] == "us"
    feats = db.execute("SELECT COUNT(*), COUNT(baseline) FROM ml_daily_features").fetchone()
    assert feats[0] == 5 * 119 and 0 < feats[1] <= feats[0]       # the transit day is not stored


def test_no_nan_reaches_the_database(db):
    from scheduled_tasks.compute_feature_correlations import run_feature_correlations
    _fill(db)
    run_feature_correlations(db, PARAMS)
    for col in ("n_eff", "spearman_rho", "pearson_r", "ci_low", "ci_high", "p_value", "q_value"):
        assert db.execute(f"SELECT COUNT(*) FROM ml_feature_correlations WHERE {col} != {col}").fetchone()[0] == 0


def test_a_failure_marks_the_run_failed_and_raises(db):
    from scheduled_tasks import compute_feature_correlations as mod
    _fill(db)
    with patch.object(mod, "compute_correlations", side_effect=RuntimeError("boom")):
        with pytest.raises(RuntimeError):
            mod.run_feature_correlations(db, PARAMS)
    status, notes = db.execute("SELECT status, notes FROM ml_runs").fetchone()
    assert status == "failed" and "boom" in notes
    assert db.execute("SELECT COUNT(*) FROM ml_feature_correlations").fetchone()[0] == 0


def test_a_run_left_running_by_a_crash_is_marked_failed(db):
    db.execute("INSERT INTO ml_runs (model, version, status, started_at) VALUES (?, '1', 'running', '2026-01-01T00:00:00Z')",
               (MODEL_NAME,))
    store.start_run(db, PARAMS)
    assert [r[0] for r in db.execute("SELECT status FROM ml_runs ORDER BY id")] == ["failed", "running"]


def _run_at(conn, ts, status="success"):
    cur = conn.execute("INSERT INTO ml_runs (model, version, status, started_at) VALUES (?, '1', ?, ?)",
                       (MODEL_NAME, status, ts))
    rid = cur.lastrowid
    for lag in (0, 1):
        conn.execute("INSERT INTO ml_feature_correlations (run_id, view, lag, feature_x, feature_y, n) "
                     "VALUES (?, 'day_to_day', ?, 'a', 'b', 40)", (rid, lag))
    conn.execute("INSERT INTO ml_daily_features (run_id, date, feature, value) VALUES (?, '2026-07-01', 'a', 1)", (rid,))
    return rid


def test_retention_keeps_recent_runs_and_one_per_week(db):
    start = datetime(2026, 10, 5, 8, 40, tzinfo=timezone.utc)          # a Monday
    ids = [_run_at(db, (start + timedelta(days=i)).strftime("%Y-%m-%dT%H:%M:%SZ")) for i in range(21)]
    old_failed = _run_at(db, "2026-01-01T00:00:00Z", status="failed")
    recent_failed = _run_at(db, datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), status="failed")
    db.commit()
    out = store.apply_retention(db, keep_daily=7)

    left = [r[0] for r in db.execute("SELECT id FROM ml_runs WHERE status='success' ORDER BY id")]
    assert left == [ids[0], ids[7]] + ids[14:]                # first of weeks 1 and 2, then the 7 latest
    assert out == {"kept_full": 7, "kept_weekly": 2, "deleted_runs": 13, "lag1_rows_trimmed": 2}
    assert db.execute("SELECT COUNT(*) FROM ml_feature_correlations WHERE run_id IN (?, ?) AND lag = 1",
                      (ids[0], ids[7])).fetchone()[0] == 0
    assert db.execute("SELECT COUNT(*) FROM ml_feature_correlations WHERE run_id = ? AND lag = 1",
                      (ids[14],)).fetchone()[0] == 1
    assert [r[0] for r in db.execute("SELECT DISTINCT run_id FROM ml_daily_features WHERE run_id IN "
                                     "(SELECT id FROM ml_runs WHERE status='success')")] == [ids[-1]]
    failed = [r[0] for r in db.execute("SELECT id FROM ml_runs WHERE status='failed'")]
    assert failed == [recent_failed] and old_failed not in failed


def test_flow_runs_against_get_conn_and_records_its_result(db, tmp_path):
    from scheduled_tasks import compute_feature_correlations as mod
    _fill(db)
    with patch.object(mod, "get_conn", return_value=sqlite3.connect(tmp_path / "t.db")), \
         patch.object(mod, "get_run_logger", return_value=MagicMock()), \
         patch.object(mod, "record_flow_result") as record:
        out = mod.compute_feature_correlations_flow.fn()
    assert out["features"] == 5 and out["robust"] >= 1 and record.call_args[0][0] == out


def test_flow_is_registered_and_scheduled_clear_of_the_health_monitor():
    from config.schedules import SCHEDULE_CONFIGS
    src = (Path(__file__).resolve().parents[1] / "app" / "deployments.py").read_text()
    assert "from scheduled_tasks.compute_feature_correlations import compute_feature_correlations_flow" in src
    assert '"compute-feature-correlations": compute_feature_correlations_flow,' in src
    cron = SCHEDULE_CONFIGS["compute-feature-correlations"][0]
    assert cron == "40 9 * * *"
    assert int(cron.split()[0]) % 15 != 0
    after = [SCHEDULE_CONFIGS[k][0] for k in ("compute-daily-summary", "check-health-gaps")]
    assert all((int(c.split()[1]), int(c.split()[0])) < (9, 40) for c in after)


def test_tables_are_registered_and_left_to_the_flow_by_pruning():
    from database import pruning
    src = (Path(__file__).resolve().parents[1] / "app" / "database" / "setup.py").read_text()
    assert "from database.ml.correlations import table as ml_correlations_table" in src
    assert "    ml_correlations_table,\n" in src
    assert {"ml_runs", "ml_daily_features", "ml_feature_correlations"} <= pruning.EXCLUDE_TABLES


def test_settings_are_editable():
    from config.editable import get_editable
    keys = set(get_editable()) if isinstance(get_editable(), dict) else set()
    import config.general as g
    for name in ("ML_CORR_MIN_PAIRS", "ML_CORR_FDR_Q", "ML_CORR_BASELINE_DAYS", "ML_CORR_BASELINE_MIN_DAYS",
                 "ML_CORR_EXCLUDE_TRANSIT", "ML_CORR_KEEP_DAILY_RUNS"):
        assert hasattr(g, name)
        assert not keys or name in keys


def test_demo_fixture_is_invented_and_shows_each_planted_link():
    import importlib.util
    path = Path(__file__).resolve().parents[1] / "scripts" / "make_demo_correlations.py"
    spec = importlib.util.spec_from_file_location("make_demo_correlations", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    out = mod.build()
    assert {cc for *_, cc in out["daily_features"]} == {"XX", "XY"}

    def cell(view, lag, x, y):
        return next(r for r in out["correlations"] if r["view"] == view and r["lag"] == lag
                    and (r["feature_x"], r["feature_y"]) in ((x, y), (y, x) if lag == 0 else (x, y)))
    assert cell("day_to_day", 0, "avg_hrv_ms", "sleep_hours")["robust"] == 1
    confound = [cell(v, 0, "movement_entropy", "temp_avg_c") for v in ("raw", "day_to_day")]
    assert confound[0]["q_value"] < 0.05 and confound[1]["q_value"] > 0.05
    assert cell("day_to_day", 1, "workout_tss", "sleep_hours")["robust"] == 1
