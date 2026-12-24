"""
database/review/unusual_spend_scan.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Runs the spending-anomaly rule over the whole history and raises what is new: one ``unusual_spend`` review item and one
``ml_anomalies`` row each, plus an ``ml_runs`` row for the run. An item already raised (open, confirmed or dismissed) is
never raised again. An open item the rule no longer flags (the payment was removed, reversed or recategorised) is
closed. ``ml_anomalies.detected_at`` holds the day the spending happened; ``created_at`` is when it was found.
"""
import json
import logging
import socket
from datetime import datetime, timezone

from database.review import service
from database.review.queue import STATUS_RESOLVED, table as queue
from database.review.unusual_spend import DOMAIN, KIND, nice_day, pounds, ref_key
from ml import spend_anomalies

logger = logging.getLogger(__name__)
MODEL_NAME = "spend-anomalies"


def _iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _payload(f: dict) -> dict:
    keys = ("type", "day", "gbp", "usual_gbp", "z", "category", "country", "name", "rows", "p95_gbp", "n_category",
            "n_country", "n_days", "normal_days")
    out = {k: f[k] for k in keys if k in f}
    out["gbp"] = round(out["gbp"], 2)
    out["name"] = " ".join(out["name"].split())[:40]
    return out


def _title(p: dict) -> str:
    if p["type"] == "payment":
        return f"Unusual spend: {pounds(p['gbp'])} at {p['name']} on {nice_day(p['day'])}"
    return f"Unusual day: {pounds(p['gbp'])} on {nice_day(p['day'])}"


def scan(conn, now: datetime | None = None) -> dict:
    now = now or datetime.now(timezone.utc)
    started = _iso(now)
    spend, days = spend_anomalies.load(conn)
    flags = spend_anomalies.detect(spend, days, now)
    params = {"z": spend_anomalies.Z_FLAG, "min_gbp": spend_anomalies.MIN_GBP, "day_window": spend_anomalies.DAY_WINDOW}
    run_id = conn.execute(
        "INSERT INTO ml_runs (model, version, status, compute_host, started_at, finished_at, days_used, features_used, params_json) "
        "VALUES (?, ?, 'success', ?, ?, ?, ?, ?, ?)",
        (MODEL_NAME, spend_anomalies.RULE_VERSION, socket.gethostname(), started, started, len({p["day"] for p in spend}),
         "amount_gbp, category, country, weekday", json.dumps(params, sort_keys=True))).lastrowid

    raised = []
    for f in flags:
        p = _payload(f)
        item = queue.add(DOMAIN, KIND, ref_key(f), _title(p)[:200], p, conn=conn)
        if item is None:
            continue
        raised.append(item)
        context = {**p, "ref": ref_key(f), "run_id": run_id, "rule_version": spend_anomalies.RULE_VERSION}
        conn.execute(
            "INSERT INTO ml_anomalies (detected_at, domain, anomaly_type, severity, context_json) VALUES (?, ?, ?, ?, ?)",
            (p["day"], DOMAIN, f"spend_{p['type']}", p["z"], json.dumps(context, sort_keys=True)))

    current = {ref_key(f) for f in flags}
    closed = 0
    for r in conn.execute("SELECT id, ref_key FROM review_queue WHERE domain = ? AND kind = ? AND status = 'open'", (DOMAIN, KIND)).fetchall():
        if r["ref_key"] not in current:
            conn.execute("UPDATE review_queue SET status = ?, resolution = 'no longer flagged', resolved_at = ?, resolved_by = 'auto', "
                         "snoozed_until = NULL WHERE id = ?", (STATUS_RESOLVED, started, r["id"]))
            closed += 1
    conn.commit()
    for item in raised:
        try:
            service.annotate(conn, item)
        except Exception:
            logger.warning("Could not explain review item %s", item, exc_info=True)
    return {"flagged": len(flags), "raised": len(raised), "closed": closed, "run_id": run_id}
