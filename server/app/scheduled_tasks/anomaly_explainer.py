"""
Anomaly explainer. Scheduled: 07:30 UTC daily (after the brief).

For each recent, still-unexplained row in ml_anomalies (newest few only) TravelNet gathers the flagged item and the days
around it and asks Trevor to say what is different. The explanation is stored by Trevor, not written back to travel.db:
the `explained` flag on the row is the owner's, and stays so. No anomalies, or the toggle off, means no model call.
"""
import json
import logging
from datetime import datetime, timedelta, timezone

from prefect import flow, get_run_logger

from database.connection import get_conn
from notifications import log_on_success, notify_on_completion
from scheduled_tasks.job_logging import logger_or_fallback
from scheduled_tasks.trevor_client import feature_on, post_explain

logger = logging.getLogger(__name__)

MAX_PER_RUN = 3
LOOKBACK_DAYS = 14
CONTEXT_CHARS = 1500
NEARBY_KEYS = ("steps", "sleep_hours", "distance_km", "spend_gbp", "transaction_count", "resting_hr", "city", "country")


def build_facts(conn, row) -> dict:
    day = str(row["detected_at"])[:10]
    try:
        ctx = json.loads(row["context_json"] or "{}")
    except ValueError:
        ctx = {}
    nearby = []
    for r in conn.execute("SELECT * FROM daily_summary WHERE date BETWEEN date(?, '-7 days') AND date(?, '+1 day') ORDER BY date",
                          (day, day)).fetchall():
        nearby.append({"date": r["date"], **{k: r[k] for k in NEARBY_KEYS if k in r.keys() and r[k] is not None}})
    return {"anomaly": {"domain": row["domain"], "type": row["anomaly_type"], "severity": row["severity"],
                        "detected_at": row["detected_at"], "context": json.dumps(ctx, sort_keys=True)[:CONTEXT_CHARS]},
            "nearby_days": nearby}


def run_anomaly_explainer(now: datetime | None = None, post=post_explain) -> dict:
    if not feature_on("anomaly"):
        return {"status": "skipped", "reason": "the master switch or the anomaly toggle is off"}
    since = ((now or datetime.now(timezone.utc)) - timedelta(days=LOOKBACK_DAYS)).strftime("%Y-%m-%d")
    done = 0
    with get_conn(read_only=True) as conn:
        rows = conn.execute("SELECT * FROM ml_anomalies WHERE explained = 0 AND detected_at >= ? ORDER BY detected_at DESC LIMIT ?",
                            (since, MAX_PER_RUN)).fetchall()
        for row in rows:
            out = post("anomaly", f"ml_anomaly:{row['id']}", build_facts(conn, row))
            done += out.get("status") in ("ok", "cached")
    return {"status": "ok", "candidates": len(rows), "explained": done}


@flow(name="Anomaly Explainer", on_failure=[notify_on_completion], on_crashed=[notify_on_completion],
      on_completion=[log_on_success], retries=1, retry_delay_seconds=300)
def anomaly_explainer_flow():
    result = run_anomaly_explainer()
    logger_or_fallback(get_run_logger, __name__).info("anomaly explainer: %s", result)
    return result


if __name__ == "__main__":
    anomaly_explainer_flow()
