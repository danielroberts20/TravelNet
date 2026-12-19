"""
database/transaction/table.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Schema and insert helpers for the transactions table.

All transaction sources (Revolut, Wise, Cash) share this single table.
The composite primary key (id, currency, source) allows the same transaction
ID to appear in multiple currencies without collision.

batch_insert() is provided for the ingest modules (revolut.py, wise.py) which
process CSV files and need to insert many rows in a single connection for
performance and atomicity.

provider / external_id record where a row came from when a bank API (banking/) supplied it; both are NULL for rows
from file uploads. Bank API rows get the id "<PREFIX>-<provider id>" so they can never collide with an upload's id.

CoL normalisation columns (col_id, amount_normalised) are populated by the
monthly backfill flow, not at ingest time — they will be NULL until that
flow has run.
"""

import logging
from dataclasses import dataclass, field

from database.base import BaseTable
from database.connection import get_conn

logger = logging.getLogger(__name__)


@dataclass
class TransactionRecord:
    id: str
    source: str
    bank: str
    timestamp: str              # ISO 8601 UTC — already converted by ingest caller
    amount: float
    currency: str
    raw: str                    # JSON-serialised original row
    amount_gbp: float | None = None
    amount_normalised: float | None = None  # populated by monthly backfill
    description: str | None = None
    payment_reference: str | None = None
    payer: str | None = None
    payee: str | None = None
    merchant: str | None = None
    fees: float = 0.0
    transaction_type: str | None = None
    transaction_detail: str | None = None
    state: str | None = None
    is_internal: int = 0
    is_interest: int = 0
    running_balance: float | None = None
    place_id: int | None = None
    col_id: int | None = None   # FK → cost_of_living(id), populated by monthly backfill
    category: str | None = None
    sub_category: str | None = None
    confidence: float | None = None
    provider: str | None = None     # bank API that supplied the row (e.g. 'endute'); NULL = file upload
    external_id: str | None = None  # the provider's own transaction id
    bank_code: str | None = None
    booking_date: str | None = None
    value_date: str | None = None
    entry_reference: str | None = None
    upstream_id: str | None = None
    provider_category: str | None = None
    provider_confidence: float | None = None
    brand_domain: str | None = None


_DDL = """
    CREATE TABLE IF NOT EXISTS transactions (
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
        place_id            INTEGER REFERENCES places(id),
        col_id              INTEGER REFERENCES cost_of_living(id),
        category            TEXT,
        sub_category        TEXT,
        confidence          REAL,
        raw                 TEXT NOT NULL,
        provider            TEXT,
        external_id         TEXT,
        PRIMARY KEY (id, currency, source)
    )
"""

# Columns added after the table first shipped: (name, declaration). init() adds any that an older database lacks.
_ADDED_COLUMNS = [
    ("provider", "TEXT"),
    ("external_id", "TEXT"),
    # What a bank API reports beyond the core columns (NULL for file uploads). The full JSON stays in `raw`.
    ("bank_code", "TEXT"),             # the bank's own transaction type (Endute proprietary_bank_transaction_code)
    ("booking_date", "TEXT"),          # YYYY-MM-DD the bank booked it
    ("value_date", "TEXT"),            # YYYY-MM-DD the money moved, when the bank says (often the real purchase day)
    ("entry_reference", "TEXT"),       # links a fee or part-payment to its parent (Wise: FEE rows point at the card payment)
    ("upstream_id", "TEXT"),           # the bank's own id (Wise: <balance>.<statement id>.<ts>, the statement id matches uploads)
    ("provider_category", "TEXT"),     # the provider's own category guess; never copied into `category`
    ("provider_confidence", "REAL"),
    ("brand_domain", "TEXT"),
]

_INDEXES = [
    "CREATE INDEX IF NOT EXISTS idx_txn_timestamp  ON transactions(timestamp)",
    "CREATE INDEX IF NOT EXISTS idx_txn_source     ON transactions(source)",
    "CREATE INDEX IF NOT EXISTS idx_txn_currency   ON transactions(currency)",
    "CREATE INDEX IF NOT EXISTS idx_txn_place      ON transactions(place_id)",
    "CREATE INDEX IF NOT EXISTS idx_txn_col        ON transactions(col_id)",
    "CREATE INDEX IF NOT EXISTS idx_txn_category   ON transactions(category)",
    """-- Partial: internal transfer detection (avoids full scan in categorise_transactions)
    CREATE INDEX IF NOT EXISTS idx_txn_is_internal_1
        ON transactions(timestamp) WHERE is_internal = 1""",
    """-- Partial: unclassified rows (avoids full scan in categorise_transactions)
    CREATE INDEX IF NOT EXISTS idx_txn_unclassified
        ON transactions(timestamp) WHERE is_internal = 0 AND category IS NULL""",
    """-- Partial: backfill GBP (avoids full scan in backfill_gbp.py)
    CREATE INDEX IF NOT EXISTS idx_txn_no_gbp
        ON transactions(timestamp) WHERE amount_gbp IS NULL""",
    """-- Partial: rows that came from a bank API (lineage, dedupe checks)
    CREATE INDEX IF NOT EXISTS idx_txn_provider_external
        ON transactions(provider, external_id) WHERE provider IS NOT NULL""",
    """-- Covering: daily summary spend queries (ML feature extraction)
    CREATE INDEX IF NOT EXISTS idx_txn_spend
        ON transactions(timestamp, amount_gbp)
        WHERE is_internal = 0 AND amount_gbp IS NOT NULL""",
]

_INSERT_SQL = """
    INSERT OR IGNORE INTO transactions (
        id, source, bank, timestamp, amount, currency,
        amount_gbp, amount_normalised,
        description, payment_reference, payer, payee, merchant,
        fees, transaction_type, transaction_detail, state,
        is_internal, is_interest, running_balance,
        place_id, col_id, category, sub_category, confidence,
        raw, provider, external_id,
        bank_code, booking_date, value_date, entry_reference, upstream_id,
        provider_category, provider_confidence, brand_domain
    ) VALUES (
        :id, :source, :bank, :timestamp, :amount, :currency,
        :amount_gbp, :amount_normalised,
        :description, :payment_reference, :payer, :payee, :merchant,
        :fees, :transaction_type, :transaction_detail, :state,
        :is_internal, :is_interest, :running_balance,
        :place_id, :col_id, :category, :sub_category, :confidence,
        :raw, :provider, :external_id,
        :bank_code, :booking_date, :value_date, :entry_reference, :upstream_id,
        :provider_category, :provider_confidence, :brand_domain
    )
"""


def add_missing_columns(conn, table_name: str, columns: list[tuple[str, str]]) -> None:
    """ALTER TABLE ... ADD COLUMN for each (name, declaration) the table does not have yet. Instant in SQLite."""
    existing = {r[1] for r in conn.execute(f"PRAGMA table_info({table_name})").fetchall()}
    for name, decl in columns:
        if name not in existing:
            conn.execute(f"ALTER TABLE {table_name} ADD COLUMN {name} {decl}")


def _as_dict(record: TransactionRecord) -> dict:
    from dataclasses import asdict
    return asdict(record)


class TransactionsTable(BaseTable[TransactionRecord]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute(_DDL)
            add_missing_columns(conn, "transactions", _ADDED_COLUMNS)
            for idx in _INDEXES:
                conn.execute(idx)

    def insert(self, record: TransactionRecord) -> bool:
        """Insert a single transaction. Returns True if inserted, False if duplicate."""
        with get_conn() as conn:
            cursor = conn.execute(_INSERT_SQL, _as_dict(record))
            return cursor.rowcount > 0

    def batch_insert(self, records: list[TransactionRecord]) -> tuple[int, int]:
        """Insert many transactions in a single connection.

        Used by the Revolut and Wise ingest modules to process a full CSV file
        atomically. Returns (inserted, skipped) counts.
        """
        inserted = skipped = 0
        with get_conn() as conn:
            cursor = conn.cursor()
            for record in records:
                cursor.execute(_INSERT_SQL, _as_dict(record))
                if cursor.rowcount == 1:
                    inserted += 1
                else:
                    skipped += 1
        return inserted, skipped


table = TransactionsTable()