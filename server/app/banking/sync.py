"""
banking/sync.py
~~~~~~~~~~~~~~~
Discovery and per-account sync, shared by every provider. The Prefect flow (scheduled_tasks/sync_bank_accounts.py)
and the CLI call these; tests call them with an in-memory database and a FixtureTransport provider.

For each account in mode shadow or live:
  1. Window: from (synced_through - BANK_SYNC_OVERLAP_DAYS), or start_date on the first sync, or
     (today - BANK_SHADOW_BACKFILL_DAYS) for a shadow account with no start date; never before start_date; to today.
  2. Fetch booked transactions; drop any dated before start_date (the uploads own those days).
  3. Map each one (banking/mapping.py) and write: live -> transactions (INSERT OR IGNORE, so re-fetching the overlap
     changes nothing), shadow -> transactions_staging (replaced, so it holds the provider's latest view).
  4. synced_through = (the later of the day the provider last received data and the day it last read the balance, or
     today) - BANK_SETTLE_LAG_DAYS. It never moves backwards. The daily summary treats a live account's dates up to synced_through as complete.

One account's failure does not stop the others; an authentication failure stops the whole provider. Each run's
result says which accounts started failing in this run, so the flow pushes once per failure, not on every run.
"""

import json
import logging
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone

from banking.errors import ProviderAuthError, ProviderError
from banking.mapping import day_of, source_for, to_row
from banking.providers.base import BankProvider
from database.banking.accounts import BankAccountRecord, upsert, validate_live
from database.transaction.table import _INSERT_SQL as TRANSACTIONS_INSERT_SQL

logger = logging.getLogger(__name__)

ROW_COLUMNS = (
    "id", "source", "bank", "timestamp", "amount", "currency", "amount_gbp", "amount_normalised",
    "description", "payment_reference", "payer", "payee", "merchant", "fees", "transaction_type",
    "transaction_detail", "state", "is_internal", "is_interest", "running_balance", "place_id", "col_id",
    "category", "sub_category", "confidence", "raw", "provider", "external_id",
    "bank_code", "booking_date", "value_date", "entry_reference", "upstream_id", "provider_category", "provider_confidence",
    "brand_domain",
)
STAGING_INSERT_SQL = (
    f"INSERT OR REPLACE INTO transactions_staging ({', '.join(ROW_COLUMNS)}, bank_account_id) "
    f"VALUES ({', '.join(':' + c for c in ROW_COLUMNS)}, :bank_account_id)"
)


@dataclass
class AccountResult:
    account_id: int
    mode: str
    fetched: int = 0
    written: int = 0
    before_start: int = 0
    synced_through: str | None = None
    error: str | None = None
    newly_failing: bool = False


@dataclass
class ProviderResult:
    provider: str
    accounts_seen: int = 0
    accounts_new: int = 0
    error: str | None = None
    accounts: list[AccountResult] = field(default_factory=list)


def _iso(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _d(value: str | None) -> date | None:
    return date.fromisoformat(value[:10]) if value else None


def _settings():
    from config import general
    return general.BANK_SYNC_OVERLAP_DAYS, general.BANK_SETTLE_LAG_DAYS, general.BANK_SHADOW_BACKFILL_DAYS


# --- discovery ----------------------------------------------------------------------------------------------------

def discover(conn, provider: BankProvider) -> tuple[int, int]:
    """Upsert every account the provider can see. Returns (seen, new). New accounts start in mode 'off'."""
    accounts = provider.list_accounts()
    new = 0
    with conn:
        for a in accounts:
            new += upsert(conn, BankAccountRecord(
                provider=provider.name,
                external_id=a.external_id,
                currency=a.currency,
                institution=a.institution,
                name=a.name,
                account_type=a.account_type,
                sandbox=int(a.sandbox),
                provider_status=a.status,
                consent_renewal_due=_iso(a.consent_renewal_due),
                data_received_at=_iso(a.data_received_at),
            ))
    return len(accounts), new


# --- one account --------------------------------------------------------------------------------------------------

def fetch_window(account: dict, today: date) -> tuple[date, date]:
    overlap, _lag, backfill = _settings()
    start = _d(account.get("start_date"))
    synced = _d(account.get("synced_through"))
    if synced is not None:
        date_from = synced - timedelta(days=overlap)
    elif start is not None:
        date_from = start
    else:
        date_from = today - timedelta(days=backfill)
    if start is not None and date_from < start:
        date_from = start
    return date_from, today


def balance_checked_on(provider: BankProvider, account: dict) -> date | None:
    """The day the provider last read this account's balance. A quiet account has no new payments to receive, but its
    balance is still read, which shows the feed is up to date. Never fails the sync."""
    try:
        balance = provider.balance(account["external_id"])
    except ProviderError as e:
        logger.warning("account %s: could not read the balance: %s", account["id"], e)
        return None
    return balance.checked_at.astimezone(timezone.utc).date() if balance and balance.checked_at else None


def next_synced_through(account: dict, today: date, checked: date | None = None) -> date:
    _overlap, lag, _backfill = _settings()
    received = max(filter(None, (_d(account.get("data_received_at")), checked)), default=today)
    candidate = min(received, today) - timedelta(days=lag)
    previous = _d(account.get("synced_through"))
    return max(candidate, previous) if previous else candidate


def _record_error(conn, account: dict, message: str) -> AccountResult:
    with conn:
        conn.execute(
            "UPDATE bank_accounts SET last_error = ?, last_sync_at = ? WHERE id = ?",
            (message[:500], _now_iso(), account["id"]),
        )
    return AccountResult(account_id=account["id"], mode=account["mode"], error=message,
                         newly_failing=not account.get("last_error"))


def relabel_staging(conn, account: dict, label: str) -> int:
    """Move an account's staging rows, including ones too old to be fetched again, to its current source label.

    `source` is part of the row key and of a txn_mismatch review item's ref_key, so the items move with their rows:
    otherwise the next reconcile would close them and raise them again, including ones already dismissed.
    Returns how many rows carried an old label.
    """
    old = conn.execute("SELECT id, currency, source FROM transactions_staging WHERE bank_account_id = ? AND source != ?",
                       (account["id"], label)).fetchall()
    for tx_id, currency, source in old:
        # OR REPLACE: if a row already exists under the new label, it and this one are the same transaction.
        conn.execute("UPDATE OR REPLACE transactions_staging SET source = ? WHERE id = ? AND currency = ? AND source = ?",
                     (label, tx_id, currency, source))
        was, now = f"|{tx_id}|{source}|{currency}", f"|{tx_id}|{label}|{currency}"
        conn.execute(
            "UPDATE OR IGNORE review_queue SET ref_key = replace(ref_key, ?, ?), payload = replace(payload, ?, ?) "
            "WHERE kind = 'txn_mismatch' AND instr(ref_key, ?) > 0",
            (was, now, json.dumps(source), json.dumps(label), was),
        )
    return len(old)


def sync_account(conn, provider: BankProvider, account: dict, today: date) -> AccountResult:
    """Fetch and write one account. Raises ProviderAuthError (after recording it) so the caller stops the provider."""
    mode = account["mode"]
    if mode not in ("shadow", "live"):
        return AccountResult(account_id=account["id"], mode=mode)
    if mode == "live":
        problems = validate_live(account)
        if problems:
            return _record_error(conn, account, "live account not configured: " + "; ".join(problems))

    start = _d(account.get("start_date"))
    date_from, date_to = fetch_window(account, today)
    result = AccountResult(account_id=account["id"], mode=mode)
    checked = balance_checked_on(provider, account)
    try:
        with conn:   # one database transaction per account: all of its rows, or none
            if mode == "shadow":
                relabel_staging(conn, account, source_for(account, provider.name))
            for tx in provider.iter_transactions(account["external_id"], date_from, date_to):
                result.fetched += 1
                if start is not None and day_of(tx, account) < start:
                    result.before_start += 1
                    continue
                row = to_row(tx, account, provider.name, provider.id_prefix, conn)
                if mode == "live":
                    result.written += conn.execute(TRANSACTIONS_INSERT_SQL, row).rowcount
                else:
                    conn.execute(STAGING_INSERT_SQL, row | {"bank_account_id": account["id"]})
                    result.written += 1
            synced = next_synced_through(account, today, checked).isoformat()
            conn.execute(
                "UPDATE bank_accounts SET synced_through = ?, last_sync_at = ?, last_error = NULL WHERE id = ?",
                (synced, _now_iso(), account["id"]),
            )
            result.synced_through = synced
    except ProviderAuthError as e:
        _record_error(conn, account, str(e))
        raise
    except ProviderError as e:
        failed = _record_error(conn, account, str(e))
        failed.fetched = result.fetched
        return failed
    return result


# --- a whole provider ---------------------------------------------------------------------------------------------

def _active_accounts(conn, provider_name: str) -> list[dict]:
    rows = conn.execute(
        "SELECT * FROM bank_accounts WHERE provider = ? AND mode IN ('shadow', 'live') ORDER BY id",
        (provider_name,),
    ).fetchall()
    return [dict(r) for r in rows]


def sync_provider(conn, provider: BankProvider, today: date | None = None) -> ProviderResult:
    today = today or datetime.now(timezone.utc).date()
    result = ProviderResult(provider=provider.name)
    try:
        result.accounts_seen, result.accounts_new = discover(conn, provider)
    except ProviderError as e:
        result.error = str(e)
        result.accounts = [_record_error(conn, a, str(e)) for a in _active_accounts(conn, provider.name)]
        return result

    accounts = _active_accounts(conn, provider.name)
    for i, account in enumerate(accounts):
        try:
            result.accounts.append(sync_account(conn, provider, account, today))
        except ProviderAuthError as e:
            result.error = str(e)
            result.accounts.append(AccountResult(account_id=account["id"], mode=account["mode"], error=str(e),
                                                 newly_failing=not account.get("last_error")))
            result.accounts.extend(_record_error(conn, a, str(e)) for a in accounts[i + 1:])
            break
    return result
