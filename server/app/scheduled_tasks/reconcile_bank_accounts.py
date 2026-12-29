"""
scheduled_tasks/reconcile_bank_accounts.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Prefect flow: compare each bank API account's rows with the manual statement uploads for the same source and raise
review-queue flags (kind txn_mismatch) where they disagree. An audit only: it never changes a transaction.

Only accounts in shadow or live mode that have a source_label are compared, and only up to the newest manual row
(statements arrive monthly, so the API's newer rows would otherwise all look "missing in manual").
It then syncs once more and compares every account with the balance the bank shows (banking/balances.py), and pushes
when the same difference has been there for two days running.
Pushes once, right away, when a newly raised mismatch has ``REVIEW_ALERT_GBP`` or more at stake; everything else is in the
daily review digest (``review-digest``).
"""
from config.editable import load_overrides
load_overrides()

from prefect import flow
from prefect.logging import get_run_logger

from banking.balances import alert_text, check_provider
from banking.reconcile import reconcile_accounts
from banking.registry import configured_providers
from banking.sync import sync_provider
from database.connection import get_conn
from database.review import digest
from notifications import log_on_success, notify_on_completion, record_flow_result, send_notification
from scheduled_tasks import refresh_spend


def check_balances() -> list:
    """Sync, then compare each account with its bank balance. A problem here never fails the reconcile."""
    from datetime import datetime, timezone

    logger = get_run_logger()
    checks = []
    for name, provider in configured_providers().items():
        before = refresh_spend.mark()
        conn = get_conn()
        try:
            if sync_provider(conn, provider).error:
                continue
            checks += check_provider(conn, provider, datetime.now(timezone.utc).date())
        except Exception:
            logger.exception("%s: balance check failed", name)
        finally:
            conn.close()
        refresh_spend.refresh(before)
    for c in checks:
        logger.info("account %s balance: %s, difference %.2f %s", c.account_id, c.status, c.difference, c.currency)
    text = alert_text(checks)
    if text:
        send_notification(title="🏦 Bank balance does not match", body=text, time_sensitive=False)
    return checks


@flow(name="Reconcile Bank Accounts", on_failure=[notify_on_completion], on_crashed=[notify_on_completion],
      on_completion=[log_on_success])
def reconcile_bank_accounts_flow():
    from config import general
    from datetime import datetime, timezone

    logger = get_run_logger()
    started = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    conn = get_conn()
    try:
        reports = reconcile_accounts(conn, general.RECONCILE_WINDOW_DAYS)
        large = digest.large_new(conn, started, general.REVIEW_ALERT_GBP)
    finally:
        conn.close()
    new = sum(r["new_flags"] for r in reports)
    for r in reports:
        logger.info("account %s: %d API rows, %d manual, %d matched, %d flagged, %d new",
                    r["account_id"], r["api_rows"], r["manual_rows"], r["matched"], r["flagged"], r["new_flags"])
    if large:
        amounts = ", ".join(f"£{i['severity']:,.2f}" for i in large[:3]) + (f" and {len(large) - 3} more" if len(large) > 3 else "")
        send_notification(title="🏦 Large bank mismatch", body=f"{len(large)} new mismatch(es) at £{general.REVIEW_ALERT_GBP:g} or more: {amounts}. See Finance → Review.",
                          time_sensitive=False)
    balances = check_balances()
    result = {"accounts": len(reports), "new_flags": new, "large": len(large), "reports": reports,
              "balances": {str(c.account_id): c.status for c in balances}}
    record_flow_result(result)
    return result
