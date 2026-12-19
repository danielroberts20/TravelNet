"""
database/banking/staging.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~
The transactions_staging table: where shadow-mode bank API accounts write.

Same columns as transactions (so the two can be compared row for row), plus the bank_accounts row it came from and
when it was fetched. Nothing reads this table for spend, daily summaries or ML: only the owner's comparisons do.
A re-fetch replaces the row, so the table always holds the provider's latest view.
"""

from database.base import BaseTable
from database.connection import get_conn
from database.transaction.table import _ADDED_COLUMNS, add_missing_columns

_DDL = """
    CREATE TABLE IF NOT EXISTS transactions_staging (
        id                  TEXT NOT NULL,
        source              TEXT NOT NULL,
        bank                TEXT NOT NULL,
        timestamp           TEXT NOT NULL,
        amount              REAL NOT NULL,
        currency            TEXT NOT NULL,
        amount_gbp          REAL,
        amount_normalised   REAL,
        description         TEXT,
        payment_reference   TEXT,
        payer               TEXT,
        payee               TEXT,
        merchant            TEXT,
        fees                REAL DEFAULT 0.0,
        transaction_type    TEXT,
        transaction_detail  TEXT,
        state               TEXT,
        is_internal         INTEGER DEFAULT 0,
        is_interest         INTEGER DEFAULT 0,
        running_balance     REAL,
        place_id            INTEGER,
        col_id              INTEGER,
        category            TEXT,
        sub_category        TEXT,
        confidence          REAL,
        raw                 TEXT NOT NULL,
        provider            TEXT,
        external_id         TEXT,
        bank_code           TEXT,
        booking_date        TEXT,
        value_date          TEXT,
        entry_reference     TEXT,
        upstream_id         TEXT,
        provider_category   TEXT,
        provider_confidence REAL,
        brand_domain        TEXT,
        bank_account_id     INTEGER REFERENCES bank_accounts(id),
        fetched_at          TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
        PRIMARY KEY (id, currency, source)
    )
"""

_EXTRA_NAMES = {"bank_code", "booking_date", "value_date", "entry_reference", "upstream_id", "provider_category", "provider_confidence", "brand_domain"}

_INDEXES = [
    "CREATE INDEX IF NOT EXISTS idx_txn_staging_account ON transactions_staging(bank_account_id, timestamp)",
]


class TransactionsStagingTable(BaseTable[dict]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute(_DDL)
            add_missing_columns(conn, "transactions_staging", [c for c in _ADDED_COLUMNS if c[0] in _EXTRA_NAMES])
            for idx in _INDEXES:
                conn.execute(idx)

    def insert(self, record: dict) -> None:
        raise NotImplementedError("banking.sync writes staging rows on its own connection")


table = TransactionsStagingTable()
