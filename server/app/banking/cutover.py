"""
banking/cutover.py
~~~~~~~~~~~~~~~~~~
From a live account's start_date on, the bank API owns that account's transactions. The Revolut and Wise upload
ingests ask LiveCutover before inserting a row, and skip rows the API already covers, so a statement uploaded after
the cutover cannot add a second copy of the same spending (the two sources use different ids and cannot be matched).
"""

import sqlite3
from datetime import date

_QUERY = """
    SELECT source_label, UPPER(currency), MIN(start_date)
    FROM bank_accounts
    WHERE mode = 'live' AND source_label IS NOT NULL AND start_date IS NOT NULL
    GROUP BY source_label, UPPER(currency)
"""


class LiveCutover:
    """Read once per upload; `covers(source, currency, day)` is then a dictionary lookup."""

    def __init__(self, conn):
        try:
            rows = conn.execute(_QUERY).fetchall()
        except sqlite3.OperationalError:     # a database without bank_accounts (older schema, minimal test schema)
            rows = []
        self._starts = {(r[0], r[1]): date.fromisoformat(r[2]) for r in rows}

    def __bool__(self) -> bool:
        return bool(self._starts)

    def covers(self, source: str, currency: str, day: date) -> bool:
        start = self._starts.get((source, (currency or "").upper()))
        return start is not None and day >= start
