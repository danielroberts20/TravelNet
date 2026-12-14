"""
database/periods/table.py
~~~~~~~~~~~~~~~~~~~~~~~~~
The `periods` table: the stretches of life the record is split into (a trip, time
at home). It is the join key for per-phase journal rules, baselines and models.

Step 1 of the long-term refactor (plans/LONG_TERM_AUDIT.md) only adds the table,
seeds one `travel` period from today's settings, and fills the derived
`daily_summary.period_id`. Reads go through `accessor.py` (step 2); COUNTRY_DEPARTURE_DATES stays
the editable source of the first start until step 6.

`daily_summary.period_id` is derived and rebuildable: `backfill_daily_summary()`
sets it from the period dates wherever it is NULL.
"""
import sqlite3
from dataclasses import dataclass
from typing import Optional

from config import general
from database.base import BaseTable
from database.connection import get_conn

HOME_DEFAULT_TIMEZONE = "Europe/London"
HOME_DEFAULT_COUNTRY = "GB"
SEED_PERIOD_NAME = "Travel"   # accessor.py syncs this period's start from COUNTRY_DEPARTURE_DATES


@dataclass
class PeriodRecord:
    name: str
    kind: str                       # 'travel' | 'home' | 'other'
    start_date: str                 # local date, YYYY-MM-DD
    end_date: Optional[str] = None  # NULL while the period is current
    home_country: Optional[str] = None
    home_timezone: Optional[str] = None
    capture_mode: str = "full"
    journal_cadence: str = "daily"            # 'daily' | 'weekly' | 'off'
    journal_retro_days: Optional[int] = None   # None: use JOURNAL_RETRO_COUNT_DAYS


class PeriodsTable(BaseTable[PeriodRecord]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS periods (
                    id             INTEGER PRIMARY KEY AUTOINCREMENT,
                    name           TEXT NOT NULL,
                    kind           TEXT NOT NULL CHECK (kind IN ('travel', 'home', 'other')),
                    start_date     TEXT NOT NULL,
                    end_date       TEXT,
                    home_country   TEXT,
                    home_timezone  TEXT,
                    capture_mode   TEXT NOT NULL DEFAULT 'full',
                    journal_cadence    TEXT NOT NULL DEFAULT 'daily'
                        CHECK (journal_cadence IN ('daily', 'weekly', 'off')),
                    journal_retro_days INTEGER,
                    created_at     TEXT NOT NULL
                        DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
                    UNIQUE (name, start_date)
                )
            """)
            cols = {r[1] for r in conn.execute("PRAGMA table_info(periods)")}
            if "journal_cadence" not in cols:    # tables made by step 1
                conn.execute("ALTER TABLE periods ADD COLUMN journal_cadence TEXT NOT NULL DEFAULT 'daily' "
                             "CHECK (journal_cadence IN ('daily', 'weekly', 'off'))")
            if "journal_retro_days" not in cols:
                conn.execute("ALTER TABLE periods ADD COLUMN journal_retro_days INTEGER")
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_periods_start ON periods(start_date)"
            )
            empty = conn.execute("SELECT COUNT(*) FROM periods").fetchone()[0] == 0
        if empty:
            self.insert(self._seed_record())

    @staticmethod
    def _seed_record() -> PeriodRecord:
        """The one period that exists today, from the current settings."""
        return PeriodRecord(
            name=SEED_PERIOD_NAME,
            kind="travel",
            start_date=general.COUNTRY_DEPARTURE_DATES["UK"].date().isoformat(),
            home_country=HOME_DEFAULT_COUNTRY,
            home_timezone=HOME_DEFAULT_TIMEZONE,
            capture_mode="full",
        )

    def insert(self, record: PeriodRecord) -> int:
        """Insert a period and return its id (existing or new). Idempotent on (name, start_date)."""
        with get_conn() as conn:
            conn.execute("""
                INSERT OR IGNORE INTO periods
                    (name, kind, start_date, end_date, home_country, home_timezone, capture_mode,
                     journal_cadence, journal_retro_days)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (record.name, record.kind, record.start_date, record.end_date,
                  record.home_country, record.home_timezone, record.capture_mode,
                  record.journal_cadence, record.journal_retro_days))
            row = conn.execute(
                "SELECT id FROM periods WHERE name = ? AND start_date = ?",
                (record.name, record.start_date),
            ).fetchone()
        return row["id"]

    def backfill_daily_summary(self) -> int:
        """Set daily_summary.period_id wherever it is NULL. Returns rows changed.

        Days before the first period start stay NULL (there is no home period yet).
        Safe to run on every startup: it only touches rows that have no period.
        """
        match = """
            SELECT p.id FROM periods p
            WHERE daily_summary.date >= p.start_date
              AND (p.end_date IS NULL OR daily_summary.date <= p.end_date)
            ORDER BY p.start_date DESC LIMIT 1
        """
        with get_conn() as conn:
            cur = conn.execute(
                f"UPDATE daily_summary SET period_id = ({match}) "
                f"WHERE period_id IS NULL AND EXISTS ({match})"
            )
            return cur.rowcount


def period_id_for(conn: sqlite3.Connection, local_date: str) -> Optional[int]:
    """Id of the period that contains `local_date` (YYYY-MM-DD), or None.

    Takes a connection so it can run inside the daily-summary transaction. The
    general lookups (current period, the start dates) are in accessor.py.
    """
    try:
        row = conn.execute("""
            SELECT id FROM periods
            WHERE start_date <= ? AND (end_date IS NULL OR end_date >= ?)
            ORDER BY start_date DESC LIMIT 1
        """, (local_date, local_date)).fetchone()
    except sqlite3.OperationalError:   # periods not created yet (e.g. a bare test database)
        return None
    return row[0] if row else None


table = PeriodsTable()
