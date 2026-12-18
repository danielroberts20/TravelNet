"""
ml/correlations/store.py
~~~~~~~~~~~~~~~~~~~~~~~~
Write a correlation run to the ml_* tables and keep their size in check.

Retention (apply_retention):
    * the latest `keep_daily` successful runs are kept in full;
    * of older successful runs, the first of each ISO week is kept with its same-day (lag 0) rows only;
    * other older successful runs are deleted;
    * failed runs older than 30 days are deleted;
    * ml_daily_features keeps the latest successful run only.
"""

from __future__ import annotations

import json
import math
import sqlite3
from datetime import datetime, timedelta, timezone
from typing import Optional

from ml.correlations.catalogue import METHOD_VERSION, MODEL_NAME

FAILED_KEEP_DAYS = 30
STALE_RUNNING_HOURS = 6
CORR_COLUMNS = ("run_id", "view", "lag", "feature_x", "feature_y", "n", "n_eff", "spearman_rho", "pearson_r",
                "ci_low", "ci_high", "p_value", "q_value", "split_half_ok", "structural", "robust")


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _clean(v):
    if isinstance(v, float) and not math.isfinite(v):
        return None
    return v


def start_run(conn: sqlite3.Connection, params: dict, compute_host: str = "local") -> int:
    """Mark runs left 'running' by a crash as failed, then open a new run row."""
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=STALE_RUNNING_HOURS)).strftime("%Y-%m-%dT%H:%M:%SZ")
    conn.execute("UPDATE ml_runs SET status = 'failed', finished_at = ?, notes = COALESCE(notes, 'abandoned') "
                 "WHERE model = ? AND status = 'running' AND started_at < ?", (_now(), MODEL_NAME, cutoff))
    cur = conn.execute(
        "INSERT INTO ml_runs (model, version, status, compute_host, started_at, params_json) VALUES (?, ?, 'running', ?, ?, ?)",
        (MODEL_NAME, METHOD_VERSION, compute_host, _now(), json.dumps(params, sort_keys=True)))
    conn.commit()
    return int(cur.lastrowid)


def fail_run(conn: sqlite3.Connection, run_id: int, error: str) -> None:
    conn.rollback()
    conn.execute("UPDATE ml_runs SET status = 'failed', finished_at = ?, notes = ? WHERE id = ?",
                 (_now(), json.dumps({"error": error[:500]}), run_id))
    conn.commit()


def save_run(conn: sqlite3.Connection, run_id: int, rows: list[dict],
             features: list[tuple],
             *, days_used: int, features_used: int, notes: dict, baselines: Optional[list[tuple]] = None) -> None:
    """Write the rows, features and baselines and mark the run successful, all in one transaction.

    Each feature is (date, feature, value, baseline, country_code[, period_id]). `baselines` are ml_baselines rows
    (ml/baselines.py); they replace the previous set, so a failed run leaves the old ones in place.
    """
    conn.executemany(
        f"INSERT INTO ml_feature_correlations ({', '.join(CORR_COLUMNS)}) VALUES ({', '.join('?' * len(CORR_COLUMNS))})",
        [tuple(_clean(run_id if c == "run_id" else r.get(c)) for c in CORR_COLUMNS) for r in rows])
    conn.executemany("INSERT INTO ml_daily_features (run_id, date, feature, value, baseline, country_code, period_id) "
                     "VALUES (?, ?, ?, ?, ?, ?, ?)",
                     [(run_id, t[0], t[1], _clean(t[2]), _clean(t[3]), t[4], t[5] if len(t) > 5 else None) for t in features])
    if baselines is not None:
        conn.execute("DELETE FROM ml_baselines")
        conn.executemany("INSERT INTO ml_baselines (scope, scope_key, feature, window_days, median, spread, n, first_date, "
                         "last_date, computed_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                         [tuple(_clean(v) for v in b) for b in baselines])
    conn.execute("UPDATE ml_runs SET status = 'success', finished_at = ?, days_used = ?, features_used = ?, notes = ? "
                 "WHERE id = ?", (_now(), days_used, features_used, json.dumps(notes, sort_keys=True), run_id))
    conn.commit()


def apply_retention(conn: sqlite3.Connection, keep_daily: int) -> dict:
    runs = conn.execute("SELECT id, started_at FROM ml_runs WHERE model = ? AND status = 'success' "
                        "ORDER BY started_at DESC, id DESC", (MODEL_NAME,)).fetchall()
    keep_full = [r[0] for r in runs[:keep_daily]]
    weekly, drop = [], []
    seen_weeks = set()
    for run_id, started in sorted(runs[keep_daily:], key=lambda r: (r[1], r[0])):
        week = datetime.fromisoformat(started.replace("Z", "+00:00")).isocalendar()[:2]
        if week in seen_weeks:
            drop.append(run_id)
        else:
            seen_weeks.add(week)
            weekly.append(run_id)

    failed_cutoff = (datetime.now(timezone.utc) - timedelta(days=FAILED_KEEP_DAYS)).strftime("%Y-%m-%dT%H:%M:%SZ")
    drop += [r[0] for r in conn.execute("SELECT id FROM ml_runs WHERE model = ? AND status = 'failed' AND started_at < ?",
                                        (MODEL_NAME, failed_cutoff))]

    lag1_trimmed = 0
    for run_id in weekly:
        lag1_trimmed += conn.execute("DELETE FROM ml_feature_correlations WHERE run_id = ? AND lag <> 0",
                                     (run_id,)).rowcount
    for run_id in drop:                      # explicit deletes: do not rely on foreign_keys being on
        conn.execute("DELETE FROM ml_feature_correlations WHERE run_id = ?", (run_id,))
        conn.execute("DELETE FROM ml_daily_features WHERE run_id = ?", (run_id,))
        conn.execute("DELETE FROM ml_runs WHERE id = ?", (run_id,))
    if keep_full:
        conn.execute("DELETE FROM ml_daily_features WHERE run_id <> ?", (keep_full[0],))
    conn.commit()
    return {"kept_full": len(keep_full), "kept_weekly": len(weekly), "deleted_runs": len(drop),
            "lag1_rows_trimmed": lag1_trimmed}
