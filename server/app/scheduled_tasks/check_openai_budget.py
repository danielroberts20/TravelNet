"""
Daily check of the estimated OpenAI credit (see openai_budget.py). Scheduled: 10:10 UTC daily.

Sends one warning push per day while the estimate is below OPENAI_CREDIT_LOW (default $2). Does nothing when the
Admin key or the calibration pair is not configured. A failed OpenAI request fails the run (the usual failure
notification) after two retries; the Dashboard card keeps showing the last good figures meanwhile.
"""
import logging

from prefect import flow, get_run_logger

from notifications import log_on_success, notify_on_completion, warning_notification
from openai_budget import get_budget

logger = logging.getLogger(__name__)


def low_credit_message(b: dict) -> str:
    left = b["remaining"]
    state = "is used up" if left <= 0 else f"is about ${left:.2f}"
    return (f"OpenAI credit {state}: estimated ${left:.2f} left of ${b['starting']:.2f} "
            f"(${b['spent']:.2f} spent since {b['since']}). It is an estimate; check the OpenAI billing page.")


@flow(name="check-openai-budget", on_failure=[notify_on_completion], on_crashed=[notify_on_completion],
      on_completion=[log_on_success], retries=2, retry_delay_seconds=60)
def check_openai_budget_flow():
    log = get_run_logger()
    b = get_budget(force=True)
    if not b.get("configured"):
        log.info("OpenAI credit estimate is not configured; nothing to check")
        return {"configured": False}
    if "error" in b and "remaining" not in b:
        raise RuntimeError(f"OpenAI costs request failed ({b['error']})")
    if "error" in b:                       # stale cache: the live request failed but there are earlier figures
        raise RuntimeError(f"OpenAI costs request failed ({b['error']}); showing figures from {b['as_of']}")
    if b["low"]:
        warning_notification(low_credit_message(b))
        log.warning("OpenAI credit low: $%.2f remaining", b["remaining"])
    else:
        log.info("OpenAI credit ok: $%.2f remaining", b["remaining"])
    return {"configured": True, "remaining": b["remaining"], "low": b["low"]}


if __name__ == "__main__":
    check_openai_budget_flow()
