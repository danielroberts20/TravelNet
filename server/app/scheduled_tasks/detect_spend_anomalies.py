"""
Find unusual spending. Scheduled daily at 08:25.

Runs the rule in ml/spend_anomalies.py over the transaction history and puts anything new on the Finance review card.
The rule itself calls no model. When the anomaly toggle is on, cards at least a week old also get a suggested
explanation from Trevor (database/review/unusual_spend_draft.py). Nothing is pushed to the phone.
"""
from prefect import flow, get_run_logger

from database.connection import get_conn
from notifications import log_on_success, notify_on_completion, record_flow_result
from scheduled_tasks.job_logging import logger_or_fallback
from scheduled_tasks.trevor_client import feature_on, post_explain


@flow(name="Detect Spend Anomalies", on_failure=[notify_on_completion], on_crashed=[notify_on_completion],
      on_completion=[log_on_success])
def detect_spend_anomalies_flow() -> dict:
    from database.review.unusual_spend_scan import scan
    with get_conn() as conn:
        result = scan(conn)
        if feature_on("anomaly"):
            from database.review.unusual_spend_draft import draft_open
            result["suggestions"] = draft_open(conn, post_explain)
    logger_or_fallback(get_run_logger, __name__).info("spend anomalies: %s", result)
    record_flow_result(result)
    return result


if __name__ == "__main__":
    detect_spend_anomalies_flow()
