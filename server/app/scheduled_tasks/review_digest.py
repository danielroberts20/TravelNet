"""
scheduled_tasks/review_digest.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Daily review digest: one push saying what is new in the review queue, what rules handled, and how many items are open.

Scheduled: every day at 05:55 (see config/schedules.py), just after the 05:40 bank reconcile run. Reads the queue and the
audit log only. Sends nothing when nothing was raised and no rule handled anything. (It began as a weekly rules-only
digest; the reconcile run's own count push was folded into this one.)
"""
from config.editable import load_overrides
load_overrides()

from prefect import flow, get_run_logger, task

from database.connection import get_conn
from database.review import digest
from notifications import log_on_success, notify_on_completion, record_flow_result, send_notification


@task
def build_digest(hours: int = 24) -> dict:
    with get_conn() as conn:
        return digest.daily(conn, hours)


@flow(name="Review Digest", on_failure=[notify_on_completion], on_crashed=[notify_on_completion], on_completion=[log_on_success])
def review_digest_flow(hours: int = 24):
    logger = get_run_logger()
    d = build_digest(hours)
    if not d["body"]:
        logger.info("Nothing new and nothing handled by rules in the last %s hours; nothing to send", hours)
        result = {"sent": False, "new": 0, "handled": 0, "open": d["open"]}
    else:
        send_notification(title="Review queue", body=d["body"], time_sensitive=False)
        result = {"sent": True, "new": d["new"], "handled": d["handled"], "open": d["open"]}
    record_flow_result(result)
    return result
