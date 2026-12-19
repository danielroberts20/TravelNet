"""
database/transaction/manual.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The transactions_manual table: manual statement rows for an account whose bank API has taken over.

From a live account's start_date the API owns that account's rows in `transactions`. A Revolut or Wise upload for a
date the API covers used to be skipped. With BANK_DIVERT_MANUAL on, those rows are kept here instead, so the
reconciliation (banking/reconcile.py) can compare the two sources and flag disagreements.

Same columns as transactions. Nothing reads this table for spend, daily summaries, ML or Trevor: only reconciliation does.
"""

from database.base import BaseTable
from database.connection import get_conn

_COLUMNS = (
    "id", "source", "bank", "timestamp", "amount", "currency", "amount_gbp", "amount_normalised", "description",
    "payment_reference", "payer", "payee", "merchant", "fees", "transaction_type", "transaction_detail", "state",
    "is_internal", "is_interest", "running_balance", "place_id", "col_id", "category", "sub_category", "confidence", "raw",
)

_DDL = """
    CREATE TABLE IF NOT EXISTS transactions_manual (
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
        diverted_at         TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
        PRIMARY KEY (id, currency, source)
    )
"""

_INDEXES = [
    "CREATE INDEX IF NOT EXISTS idx_txn_manual_source ON transactions_manual(source, currency, timestamp)",
]

_INSERT_SQL = (
    f"INSERT OR IGNORE INTO transactions_manual ({', '.join(_COLUMNS)}) "
    f"VALUES ({', '.join(':' + c for c in _COLUMNS)})"
)


def add(cursor, row: dict) -> bool:
    """Keep one diverted manual row on the caller's cursor. Returns False when it is already here."""
    return cursor.execute(_INSERT_SQL, {c: row.get(c) for c in _COLUMNS}).rowcount == 1


class TransactionsManualTable(BaseTable[dict]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute(_DDL)
            for idx in _INDEXES:
                conn.execute(idx)

    def insert(self, record: dict) -> None:
        raise NotImplementedError("the upload ingests divert rows with manual.add() on their own connection")


table = TransactionsManualTable()
