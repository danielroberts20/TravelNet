"""
scheduled_tasks/review_digest.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Weekly digest of what the review rules did, so nothing a rule handles disappears unseen.

Scheduled: Sundays 08:00 (see config/schedules.py). Reads the audit log only (``review_actions``); sends one push when
at least one item was handled by a rule in the last seven days (and was not undone), and nothing otherwise.
"""
from config.editable import load_overrides
load_overrides()

from prefect import flow, get_run_logger, task

from database.connection import get_conn
from database.review import rules
from notifications import log_on_success, notify_on_completion, record_flow_result, send_notification


@task
def build_digest(days: int = 7) -> dict:
    with get_conn() as conn:
        return rules.digest(conn, days)


@flow(name="Review Digest", on_failure=[notify_on_completion], on_crashed=[notify_on_completion], on_completion=[log_on_success])
def review_digest_flow(days: int = 7):
    logger = get_run_logger()
    d = build_digest(days)
    if d["total"] == 0:
        logger.info("No items handled by rules in the last %s days; nothing to send", days)
        result = {"sent": False, "handled": 0}
    else:
        send_notification(title="Review rules this week", body=f"{d['total']} item{'' if d['total'] == 1 else 's'} handled by rules: {d['body']}",
                          time_sensitive=False)
        result = {"sent": True, "handled": d["total"]}
    record_flow_result(result)
    return result
