"""
database/banking/balance_checks.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The bank_balance_checks table: one row per account per daily comparison with the bank's own balance (banking/balances.py).
"""

from database.base import BaseTable
from database.connection import get_conn

_DDL = """
    CREATE TABLE IF NOT EXISTS bank_balance_checks (
        id               INTEGER PRIMARY KEY AUTOINCREMENT,
        bank_account_id  INTEGER NOT NULL REFERENCES bank_accounts(id),
        checked_at       TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
        mode             TEXT NOT NULL,              -- shadow (staging rows) or live (ledger rows)
        balance          REAL NOT NULL,              -- what the bank shows
        pending          REAL NOT NULL,              -- payments not booked yet, already in the balance
        rows_total       REAL NOT NULL,              -- the sum of our rows for the account
        opening          REAL NOT NULL,              -- balance - pending - rows_total: constant while the rows are right
        difference       REAL NOT NULL,              -- opening, less the opening of the baseline check
        status           TEXT NOT NULL CHECK (status IN ('baseline', 'ok', 'waiting', 'wrong')),
        alerted          INTEGER NOT NULL DEFAULT 0
    )
"""

_INDEX = "CREATE INDEX IF NOT EXISTS idx_bank_balance_checks_account ON bank_balance_checks(bank_account_id, id)"


class BankBalanceChecksTable(BaseTable[dict]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute(_DDL)
            conn.execute(_INDEX)

    def insert(self, record: dict) -> None:
        raise NotImplementedError("banking.balances writes these rows")


table = BankBalanceChecksTable()
