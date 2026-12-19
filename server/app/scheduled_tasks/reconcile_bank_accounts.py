"""
scheduled_tasks/reconcile_bank_accounts.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Prefect flow: compare each bank API account's rows with the manual statement uploads for the same source and raise
review-queue flags (kind txn_mismatch) where they disagree. An audit only: it never changes a transaction.

Only accounts in shadow or live mode that have a source_label are compared, and only up to the newest manual row
(statements arrive monthly, so the API's newer rows would otherwise all look "missing in manual").
Pushes one notification when new flags were raised.
"""
from config.editable import load_overrides
load_overrides()

from prefect import flow
from prefect.logging import get_run_logger

from banking.reconcile import reconcile_accounts
from database.connection import get_conn
from notifications import log_on_success, notify_on_completion, record_flow_result, send_notification


@flow(name="Reconcile Bank Accounts", on_failure=[notify_on_completion], on_crashed=[notify_on_completion],
      on_completion=[log_on_success])
def reconcile_bank_accounts_flow():
    from config import general

    logger = get_run_logger()
    conn = get_conn()
    try:
        reports = reconcile_accounts(conn, general.RECONCILE_WINDOW_DAYS)
    finally:
        conn.close()
    new = sum(r["new_flags"] for r in reports)
    for r in reports:
        logger.info("account %s: %d API rows, %d manual, %d matched, %d flagged, %d new",
                    r["account_id"], r["api_rows"], r["manual_rows"], r["matched"], r["flagged"], r["new_flags"])
    if new:
        send_notification(title="🏦 Bank reconcile", body=f"{new} new mismatch(es) to review in the Finance review queue",
                          time_sensitive=False)
    result = {"accounts": len(reports), "new_flags": new, "reports": reports}
    record_flow_result(result)
    return result
