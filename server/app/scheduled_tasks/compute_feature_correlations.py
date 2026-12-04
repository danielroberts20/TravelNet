"""
Feature correlations for the ML page.
Scheduled: daily at 09:40 in the trip's current timezone, like every schedule (see config/schedules.py): after
compute-daily-summary (08:00) and check-health-gaps (09:00), and clear of the health monitor's quarter-hour ticks.

Reads daily_summary and the unresolved health gaps, builds the cleaned feature table (ml/correlations/features.py),
computes every pair in three views at lags 0 and 1 (ml/correlations/stats.py) and writes one run to ml_runs,
ml_daily_features and ml_feature_correlations (ml/correlations/store.py). No notification on success; a failure
or crash alerts through the usual hooks and the run is marked failed.
"""

from __future__ import annotations

import time

from prefect import flow, get_run_logger
from config.editable import load_overrides

load_overrides()

from config.general import (
    ML_CORR_BASELINE_DAYS,
    ML_CORR_BASELINE_MIN_DAYS,
    ML_CORR_EXCLUDE_TRANSIT,
    ML_CORR_FDR_Q,
    ML_CORR_KEEP_DAILY_RUNS,
    ML_CORR_MIN_PAIRS,
)
from database.connection import get_conn
from ml.correlations.catalogue import EXCLUDED, FAMILIES
from ml.correlations.features import build_feature_table, load_inputs
from ml.correlations.stats import compute_correlations
from ml.correlations.store import apply_retention, fail_run, save_run, start_run
from notifications import log_on_success, notify_on_completion, record_flow_result


def _params() -> dict:
    return {"min_pairs": int(ML_CORR_MIN_PAIRS), "fdr_q": float(ML_CORR_FDR_Q),
            "baseline_days": int(ML_CORR_BASELINE_DAYS), "baseline_min_days": int(ML_CORR_BASELINE_MIN_DAYS),
            "exclude_transit": bool(ML_CORR_EXCLUDE_TRANSIT), "keep_daily_runs": int(ML_CORR_KEEP_DAILY_RUNS)}


def run_feature_correlations(conn, params: dict) -> dict:
    """The whole job against an open connection (the flow and the tests both call this)."""
    started = time.monotonic()
    run_id = start_run(conn, params)
    try:
        days, gaps = load_inputs(conn)
        table = build_feature_table(days, gaps, exclude_transit=params["exclude_transit"],
                                    min_valid_days=params["min_pairs"])
        result = compute_correlations(table, min_pairs=params["min_pairs"], fdr_q=params["fdr_q"],
                                      baseline_days=params["baseline_days"],
                                      baseline_min_days=params["baseline_min_days"])
        features = []
        for f in table.features:
            vals, base = table.values[f.key], result.baseline[f.key]
            for ts in table.values.index:
                v, b, cc = vals.loc[ts], base.loc[ts], table.country.loc[ts]
                if v == v:                                     # skip NaN days
                    features.append((ts.strftime("%Y-%m-%d"), f.key, float(v), None if b != b else float(b),
                                     cc if isinstance(cc, str) else None))
        tested = [r for r in result.rows if r["q_value"] is not None]
        summary = {
            "run_id": run_id,
            "days_in_range": table.days_in_range,
            "transit_days_excluded": table.transit_days_excluded,
            "features": len(table.features),
            "pairs": len(result.rows),
            "significant_day_to_day": sum(1 for r in tested if r["view"] == "day_to_day"
                                          and r["q_value"] < params["fdr_q"]),
            "robust": sum(r["robust"] for r in result.rows),
        }
        notes = {"features": [{"key": f.key, "label": f.label, "unit": f.unit, "family": f.family,
                               "calendar_proxy": f.calendar_proxy,
                               "valid_days": int(table.values[f.key].notna().sum())} for f in table.features],
                 "families": FAMILIES,
                 "excluded_this_run": table.excluded, "excluded_by_design": EXCLUDED,
                 "transit_days_excluded": table.transit_days_excluded}
        save_run(conn, run_id, result.rows, features, days_used=len(days), features_used=len(table.features),
                 notes=notes)
    except Exception as e:
        fail_run(conn, run_id, f"{type(e).__name__}: {e}")
        raise
    summary["retention"] = apply_retention(conn, params["keep_daily_runs"])
    summary["seconds"] = round(time.monotonic() - started, 1)
    return summary


@flow(name="compute-feature-correlations", on_failure=[notify_on_completion], on_crashed=[notify_on_completion],
      on_completion=[log_on_success])
def compute_feature_correlations_flow() -> dict:
    """Nightly feature correlations for the Dashboard's ML page."""
    log = get_run_logger()
    conn = get_conn()
    try:
        summary = run_feature_correlations(conn, _params())
    finally:
        conn.close()
    log.info("Feature correlations: %s", summary)
    record_flow_result(summary)
    return summary


if __name__ == "__main__":
    compute_feature_correlations_flow()
