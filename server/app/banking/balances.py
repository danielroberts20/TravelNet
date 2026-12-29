"""
banking/balances.py
~~~~~~~~~~~~~~~~~~~
The daily check of our rows against the balance the bank shows.

balance - pending - (sum of our rows) is the account's opening balance, and it never changes while the rows are right. The
first check of an account in a mode is its baseline. After that, a different opening balance means a row is missing,
doubled, withdrawn or has the wrong amount. A payment can be booked between two requests, so a difference only counts
as wrong when the next check finds the same one again; it is then reported once.

The baseline is taken as right. After fixing or accepting a difference, `python -m banking.cli rebase <id>` starts again.
"""

import logging
from dataclasses import dataclass
from datetime import date, timedelta

from banking.errors import ProviderError
from banking.mapping import source_for
from banking.providers.base import BankProvider

logger = logging.getLogger(__name__)

PENDING_DAYS = 30
CENT = 0.005


@dataclass
class BalanceCheck:
    account_id: int
    name: str
    currency: str
    status: str
    difference: float
    alert: bool = False


def rows_total(conn, account: dict, provider_name: str) -> float:
    """The sum of the rows this feed has written for the account: the ledger when live, staging in shadow."""
    if account["mode"] == "live":
        row = conn.execute("SELECT COALESCE(SUM(amount), 0) FROM transactions WHERE provider = ? AND source = ? AND currency = ?",
                           (provider_name, source_for(account, provider_name), account["currency"])).fetchone()
    else:
        row = conn.execute("SELECT COALESCE(SUM(amount), 0) FROM transactions_staging WHERE bank_account_id = ?",
                           (account["id"],)).fetchone()
    return round(row[0], 2)


def check_account(conn, provider: BankProvider, account: dict, today: date) -> BalanceCheck | None:
    """Compare one account and store the result. None when the provider gives no balance."""
    balance = provider.balance(account["external_id"])
    if balance is None:
        return None
    pending = provider.pending_total(account["external_id"], today - timedelta(days=PENDING_DAYS), today)
    total = rows_total(conn, account, provider.name)
    opening = round(balance.amount - pending - total, 2)

    base = conn.execute("SELECT id, opening FROM bank_balance_checks WHERE bank_account_id = ? AND status = 'baseline' "
                        "ORDER BY id DESC LIMIT 1", (account["id"],)).fetchone()
    last = conn.execute("SELECT mode, status, difference, alerted FROM bank_balance_checks WHERE bank_account_id = ? "
                        "ORDER BY id DESC LIMIT 1", (account["id"],)).fetchone()
    alert = False
    if base is None or last["mode"] != account["mode"]:
        status, difference = "baseline", 0.0
    else:
        difference = round(opening - base["opening"], 2)
        same = abs(difference - last["difference"]) < CENT
        if abs(difference) < CENT:
            status = "ok"
        elif same and last["status"] in ("waiting", "wrong"):
            status, alert = "wrong", not last["alerted"]
        else:
            status = "waiting"
    told = alert or bool(status == "wrong" and last and last["alerted"])
    conn.execute(
        "INSERT INTO bank_balance_checks (bank_account_id, mode, balance, pending, rows_total, opening, difference, status, alerted) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (account["id"], account["mode"], balance.amount, pending, total, opening, difference, status, int(told)))
    return BalanceCheck(account["id"], account.get("name") or account.get("institution") or str(account["id"]),
                        account["currency"], status, difference, alert)


def check_provider(conn, provider: BankProvider, today: date) -> list[BalanceCheck]:
    """Check every active account of one provider. Accounts whose last sync failed are left for the sync alert."""
    accounts = [dict(r) for r in conn.execute(
        "SELECT * FROM bank_accounts WHERE provider = ? AND mode IN ('shadow', 'live') AND sandbox = 0 AND last_error IS NULL "
        "ORDER BY id", (provider.name,)).fetchall()]
    checks = []
    for account in accounts:
        try:
            with conn:
                found = check_account(conn, provider, account, today)
        except ProviderError as e:
            logger.warning("account %s: balance check skipped: %s", account["id"], e)
            continue
        if found:
            checks.append(found)
    return checks


def rebase(conn, account_id: int) -> bool:
    """Accept the newest check's opening balance as right from now on. False when the account was never checked."""
    last = conn.execute("SELECT id FROM bank_balance_checks WHERE bank_account_id = ? ORDER BY id DESC LIMIT 1",
                        (account_id,)).fetchone()
    if last is None:
        return False
    with conn:
        conn.execute("UPDATE bank_balance_checks SET status = 'baseline', difference = 0, alerted = 0 WHERE id = ?", (last["id"],))
    return True


def alert_text(checks: list[BalanceCheck]) -> str | None:
    lines = [f"{c.name}: the bank shows {abs(c.difference):,.2f} {c.currency} {'more' if c.difference > 0 else 'less'} than our records"
             for c in checks if c.alert]
    return "\n".join(lines) or None
