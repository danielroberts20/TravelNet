"""
database/openai_credit/table.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Balances entered by hand for the OpenAI credit estimate (openai_budget.py). Append-only: the newest row is the one in
force and the older ones are the history the Dashboard shows.
"""
from dataclasses import dataclass
from typing import Optional

from database.base import BaseTable
from database.connection import get_conn


@dataclass
class CreditRecord:
    set_at: str             # UTC, YYYY-MM-DDTHH:MM:SSZ
    kind: str               # 'set' (balance read off the billing page) or 'topup'
    amount: float           # what was typed
    balance: float          # the starting balance in force after this entry
    since_day: str          # spend is counted from 00:00 UTC on this day ...
    spent_baseline: float   # ... minus what had already been spent that day when the balance was read


class OpenAiCreditTable(BaseTable[CreditRecord]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS openai_credit_entries (
                    id             INTEGER PRIMARY KEY AUTOINCREMENT,
                    set_at         TEXT NOT NULL,
                    kind           TEXT NOT NULL CHECK (kind IN ('set','topup')),
                    amount         REAL NOT NULL,
                    balance        REAL NOT NULL,
                    since_day      TEXT NOT NULL,
                    spent_baseline REAL NOT NULL DEFAULT 0
                )
            """)

    def insert(self, record: CreditRecord) -> None:
        with get_conn() as conn:
            conn.execute(
                "INSERT INTO openai_credit_entries (set_at, kind, amount, balance, since_day, spent_baseline) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (record.set_at, record.kind, record.amount, record.balance, record.since_day, record.spent_baseline))

    def recent(self, limit: int = 5) -> list[CreditRecord]:
        """Newest first."""
        with get_conn(read_only=True) as conn:
            rows = conn.execute(
                "SELECT set_at, kind, amount, balance, since_day, spent_baseline FROM openai_credit_entries "
                "ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
        return [CreditRecord(*tuple(r)) for r in rows]

    def latest(self) -> Optional[CreditRecord]:
        rows = self.recent(1)
        return rows[0] if rows else None


table = OpenAiCreditTable()
