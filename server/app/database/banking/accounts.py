"""
database/banking/accounts.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The bank_accounts table: one row per account a bank API (banking/) can see.

Rows are discovered by the sync-bank-accounts flow (or `python -m banking.cli discover`) and start in mode 'off'.
The owner decides what each account does:

  off     not fetched.
  shadow  fetched into transactions_staging only, never into transactions. Used to compare an API with the file
          uploads before trusting it.
  live    fetched into transactions from start_date on. From start_date the API replaces file uploads for this
          (source_label, currency): the Revolut and Wise upload ingests skip those rows (banking/cutover.py), and
          spend completeness for coverage_source comes from synced_through instead of upload_log.

A live account needs source_label, bank and start_date (validate_live() says what is missing).

Discovery refreshes only the provider's facts (institution, name, type, status, consent date, when data last
arrived). It never changes the owner's choices (mode, labels, dates).
"""

import sqlite3
from dataclasses import dataclass

from database.base import BaseTable
from database.connection import get_conn

MODES = ("off", "shadow", "live")

_DDL = """
    CREATE TABLE IF NOT EXISTS bank_accounts (
        id                   INTEGER PRIMARY KEY AUTOINCREMENT,
        provider             TEXT NOT NULL,              -- e.g. 'endute'
        external_id          TEXT NOT NULL,              -- the provider's account id
        institution          TEXT,                       -- as the provider reports it
        name                 TEXT,
        account_type         TEXT,                       -- current, savings, credit_card, ...
        currency             TEXT NOT NULL,
        sandbox              INTEGER NOT NULL DEFAULT 0, -- the provider's own test account
        provider_status      TEXT,
        consent_renewal_due  TEXT,                       -- ISO date-time; NULL where consent does not expire
        data_received_at     TEXT,                       -- when the provider last received data from the bank
        -- The owner's choices
        mode                 TEXT NOT NULL DEFAULT 'off' CHECK (mode IN ('off', 'shadow', 'live')),
        bank                 TEXT,                       -- transactions.bank for this account's rows, e.g. 'Revolut'
        source_label         TEXT,                       -- transactions.source, e.g. 'revolut' or a Wise account key
        coverage_source      TEXT,                       -- upload_log source this account stands in for once live
        start_date           TEXT,                       -- first local date written to transactions (the cutover)
        end_date             TEXT,                       -- last date the account has data (closed accounts)
        -- Sync state
        synced_through       TEXT,                       -- every transaction up to this date is assumed in
        last_sync_at         TEXT,
        last_error           TEXT,
        discovered_at        TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
        UNIQUE(provider, external_id)
    )
"""

_INDEXES = [
    "CREATE INDEX IF NOT EXISTS idx_bank_accounts_mode ON bank_accounts(mode)",
]


@dataclass
class BankAccountRecord:
    provider: str
    external_id: str
    currency: str
    institution: str | None = None
    name: str | None = None
    account_type: str | None = None
    sandbox: int = 0
    provider_status: str | None = None
    consent_renewal_due: str | None = None
    data_received_at: str | None = None


_UPSERT_SQL = """
    INSERT INTO bank_accounts (
        provider, external_id, currency, institution, name, account_type, sandbox,
        provider_status, consent_renewal_due, data_received_at
    ) VALUES (
        :provider, :external_id, :currency, :institution, :name, :account_type, :sandbox,
        :provider_status, :consent_renewal_due, :data_received_at
    )
    ON CONFLICT(provider, external_id) DO UPDATE SET
        currency            = excluded.currency,
        institution         = excluded.institution,
        name                = excluded.name,
        account_type        = excluded.account_type,
        sandbox             = excluded.sandbox,
        provider_status     = excluded.provider_status,
        consent_renewal_due = excluded.consent_renewal_due,
        data_received_at    = excluded.data_received_at
"""


def upsert(conn, record: BankAccountRecord) -> bool:
    """Insert a discovered account, or refresh the provider's facts on a known one. Returns True if it is new."""
    from dataclasses import asdict
    known = conn.execute(
        "SELECT 1 FROM bank_accounts WHERE provider = ? AND external_id = ?", (record.provider, record.external_id)
    ).fetchone()
    conn.execute(_UPSERT_SQL, asdict(record))
    return known is None


def validate_live(account: dict) -> list[str]:
    """What a live account is missing; empty when it may go live."""
    return [f"{field} is not set" for field in ("source_label", "bank", "start_date") if not account.get(field)]


def feed_owned_sources(conn) -> set[str]:
    """Upload sources ('revolut', 'wise', ...) that need no more statements: every account of that bank is live."""
    try:
        rows = conn.execute(
            "SELECT LOWER(COALESCE(coverage_source, bank, institution)) AS source, MIN(mode = 'live') AS all_live "
            "FROM bank_accounts WHERE sandbox = 0 AND end_date IS NULL GROUP BY 1").fetchall()
    except sqlite3.OperationalError:     # a database without bank_accounts
        return set()
    return {r[0] for r in rows if r[0] and r[1]}


class BankAccountsTable(BaseTable[BankAccountRecord]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute(_DDL)
            for idx in _INDEXES:
                conn.execute(idx)

    def insert(self, record: BankAccountRecord) -> None:
        with get_conn() as conn:
            upsert(conn, record)


table = BankAccountsTable()
