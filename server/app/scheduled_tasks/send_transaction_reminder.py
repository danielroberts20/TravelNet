from config.editable import load_overrides
load_overrides()

from prefect import task, flow
from prefect.logging import get_run_logger

from database.banking.accounts import feed_owned_sources
from database.connection import get_conn
from scheduled_tasks.daily_summary.transactions import REQUIRED_UPLOAD_SOURCES
from notifications import send_notification, record_flow_result, notify_on_completion, log_on_success


NAMES = {"revolut": "Revolut", "wise": "Wise", "commbank": "CommBank"}


def still_uploaded() -> list[str]:
    """The banks whose statements are still uploaded by hand: all of them, less those a live bank feed has replaced."""
    with get_conn(read_only=True) as conn:
        owned = feed_owned_sources(conn)
    return [NAMES.get(s, s) for s in REQUIRED_UPLOAD_SOURCES if s not in owned]


@task
def send_transaction_reminder_task() -> dict:
    logger = get_run_logger()
    banks = still_uploaded()
    if not banks:
        logger.info("Every bank has a live feed; no reminder needed")
        return {"skipped": True}
    logger.info("Sending transaction upload reminder notification...")
    resp = send_notification(
        title="Upload Transactions 💰",
        body=f"Don't forget to upload last month's statements: {', '.join(banks)}"
    )
    logger.info("Notification response: %s", resp)
    return resp


@flow(name="Send Transaction Reminder", on_failure=[notify_on_completion], on_crashed=[notify_on_completion], on_completion=[log_on_success])
def send_transaction_reminder_flow():
    result = send_transaction_reminder_task()
    record_flow_result(result)
    return result
