"""
database/schema_version/table.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The schema ledger: one row per recorded schema step.

This is only the ledger. The tables still create themselves with
`CREATE TABLE IF NOT EXISTS`; a numbered migration runner that replaces that
pattern is a later step (see plans/LONG_TERM_DATA_MODEL.md). Recording the
version now means a rebuilt database and production can be compared.

Bump CURRENT_SCHEMA_VERSION and SCHEMA_VERSION_NOTE whenever a change adds or
alters a table. init() records the current version once, so a restart never
adds duplicate rows.
"""
from dataclasses import dataclass

from database.base import BaseTable
from database.connection import get_conn

CURRENT_SCHEMA_VERSION = 1
SCHEMA_VERSION_NOTE = "Baseline ledger; adds periods and daily_summary.period_id"


@dataclass
class SchemaVersionRecord:
    version: int
    note: str


class SchemaVersionTable(BaseTable[SchemaVersionRecord]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS schema_version (
                    version     INTEGER PRIMARY KEY,
                    applied_at  TEXT NOT NULL
                        DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
                    note        TEXT
                )
            """)
        self.insert(SchemaVersionRecord(CURRENT_SCHEMA_VERSION, SCHEMA_VERSION_NOTE))

    def insert(self, record: SchemaVersionRecord) -> None:
        """Record a version. A version that is already recorded is left alone."""
        with get_conn() as conn:
            conn.execute(
                "INSERT OR IGNORE INTO schema_version (version, note) VALUES (?, ?)",
                (record.version, record.note),
            )

    def current(self) -> int:
        with get_conn(read_only=True) as conn:
            row = conn.execute("SELECT MAX(version) FROM schema_version").fetchone()
        return row[0] or 0


table = SchemaVersionTable()
