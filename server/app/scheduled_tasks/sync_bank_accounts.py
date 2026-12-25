"""
scheduled_tasks/sync_bank_accounts.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Prefect flow: fetch transactions from every configured bank API (banking/).

Runs every few hours. With no provider key in .env it does nothing and succeeds. Accounts start in mode 'off', so a
new key changes nothing until the owner puts an account into shadow or live (python -m banking.cli).

Pushes one notification when an account starts failing, not on every failing run. Consent-renewal and
subscription alerts come with the Watchdog work that follows.
"""
from config.editable import load_overrides
load_overrides()

from dataclasses import asdict

from prefect import flow, task
from prefect.logging import get_run_logger

from banking.registry import configured_providers
from banking.sync import sync_provider
from database.connection import get_conn
from notifications import log_on_success, notify_on_completion, record_flow_result, send_notification
from scheduled_tasks import refresh_spend


def _failure_push(results) -> None:
    lines = [
        f"{r.provider} account {a.account_id}: {a.error}"
        for r in results for a in r.accounts if a.newly_failing and a.error
    ]
    if lines:
        send_notification(title="🏦 Bank sync", body="\n".join(lines[:5]) + ("\n…" if len(lines) > 5 else ""),
                          time_sensitive=False)


@task
def sync_one_provider(name: str, provider):
    logger = get_run_logger()
    before = refresh_spend.mark()
    conn = get_conn()
    try:
        result = sync_provider(conn, provider)
    finally:
        conn.close()
    refresh_spend.refresh(before)
    logger.info(
        "%s: %d accounts seen (%d new), %d synced, %d failing",
        name, result.accounts_seen, result.accounts_new,
        sum(1 for a in result.accounts if not a.error), sum(1 for a in result.accounts if a.error),
    )
    return result


def _match_spend_notes() -> dict:
    """Pair pending Shortcut spend notes with the transactions this sync may just have brought in. Never fails the sync."""
    try:
        from spend_notes.match import match_pending
        with get_conn() as conn:
            return match_pending(conn)
    except Exception:
        get_run_logger().exception("spend-note matching failed")
        return {}


@flow(name="Sync Bank Accounts", on_failure=[notify_on_completion], on_crashed=[notify_on_completion],
      on_completion=[log_on_success])
def sync_bank_accounts_flow():
    logger = get_run_logger()
    providers = configured_providers()
    if not providers:
        logger.info("No bank API provider is configured; nothing to do")
        _match_spend_notes()
        result = {"providers": 0, "accounts_synced": 0, "rows_written": 0, "accounts_failing": 0}
        record_flow_result(result)
        return result

    results = [sync_one_provider(name, p) for name, p in providers.items()]
    _failure_push(results)
    spend_notes = _match_spend_notes()

    accounts = [a for r in results for a in r.accounts]
    result = {
        "providers": len(results),
        "accounts_synced": sum(1 for a in accounts if not a.error and a.mode in ("shadow", "live")),
        "rows_written": sum(a.written for a in accounts),
        "accounts_failing": sum(1 for a in accounts if a.error),
        "provider_errors": {r.provider: r.error for r in results if r.error},
        "accounts": [asdict(a) for a in accounts],
        "spend_notes": spend_notes,
    }
    record_flow_result(result)
    return result
