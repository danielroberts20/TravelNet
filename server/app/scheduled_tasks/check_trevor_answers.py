"""
Weekly check of Trevor's answers. Scheduled: Mondays 10:30.

Calls Trevor's POST /evals/weekly, which asks ten fixed questions and scores them, and sends one warning push if any
fail, the run stops early, it is skipped for budget, or the month's evaluation spend passes 70% of its budget. The
reply holds counts, question ids and cost only. Trevor enforces the budget and only ever runs the weekly set from here;
the full question set is run by hand. No retries: a second attempt would spend the money again.
"""
import httpx
from prefect import flow, get_run_logger

from config.settings import settings
from notifications import log_on_success, notify_on_completion, warning_notification


def post_weekly(post=httpx.post) -> dict:
    r = post(f"{settings.trevor_url}/evals/weekly", headers={"x-api-key": settings.trevor_api_key}, timeout=900)
    r.raise_for_status()
    return r.json()


def warning_for(result: dict) -> str | None:
    """The push to send, or None when all is well."""
    if result.get("skipped"):
        return f"Trevor's weekly check was skipped: {result['skipped']} (${result['month_spend_usd']:.2f} this month)."
    parts = []
    if result["passed"] < result["total"]:
        parts.append(f"{result['passed']} of {result['total']} passed (failed: {', '.join(result['failed'])})")
    if result.get("stopped"):
        parts.append(f"stopped early: {result['stopped']}")
    if result.get("budget_warning"):
        parts.append(f"${result['month_spend_usd']:.2f} of the ${result['month_budget_usd']:.2f} monthly budget used")
    return "Trevor's weekly check: " + "; ".join(parts) + "." if parts else None


@flow(name="Check Trevor Answers", on_failure=[notify_on_completion], on_crashed=[notify_on_completion],
      on_completion=[log_on_success])
def check_trevor_answers_flow():
    log = get_run_logger()
    result = post_weekly()
    log.info("Weekly evaluation: %s", result)
    message = warning_for(result)
    if message:
        warning_notification(message)
    return result


if __name__ == "__main__":
    check_trevor_answers_flow()
