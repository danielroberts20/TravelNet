"""
database/transaction/decisions.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
What the categorise flow wrote to each transaction, which step answered, and what was there before.

It serves three things:

  * **Undo.** ``undo(run_at)`` puts back what a run overwrote:  python -m database.transaction.decisions <run_at>
  * **Shadow mode.** Beside what was written, ``local_*`` holds what merchant memory and the local model would have
    said, so the two can be compared before the local steps are allowed to write anything.
  * **Provenance.** Which step a category came from: memory, the local model or OpenAI.

No merchant names or amounts are stored; the transaction row holds those.
"""

import sys
from dataclasses import dataclass
from datetime import datetime, timezone

from database.base import BaseTable
from database.connection import get_conn

_DDL = """
    CREATE TABLE IF NOT EXISTS category_decisions (
        run_at                 TEXT NOT NULL,
        id                     TEXT NOT NULL,
        source                 TEXT NOT NULL,
        currency               TEXT NOT NULL,
        mode                   TEXT NOT NULL CHECK (mode IN ('off', 'shadow', 'live')),
        step                   TEXT NOT NULL CHECK (step IN ('memory', 'model', 'openai')),
        category               TEXT,
        sub_category           TEXT,
        confidence             REAL,
        previous_category      TEXT,
        previous_sub_category  TEXT,
        previous_confidence    REAL,
        local_step             TEXT,
        local_category         TEXT,
        local_sub_category     TEXT,
        local_confidence       REAL,
        undone_at              TEXT,
        PRIMARY KEY (run_at, id, currency, source)
    )
"""


@dataclass
class DecisionRecord:
    run_at: str
    id: str
    source: str
    currency: str
    mode: str
    step: str
    category: str | None = None
    sub_category: str | None = None
    confidence: float | None = None
    previous_category: str | None = None
    previous_sub_category: str | None = None
    previous_confidence: float | None = None
    local_step: str | None = None
    local_category: str | None = None
    local_sub_category: str | None = None
    local_confidence: float | None = None


_COLUMNS = tuple(DecisionRecord.__dataclass_fields__)


class CategoryDecisionsTable(BaseTable[DecisionRecord]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute(_DDL)

    def insert(self, record: DecisionRecord, conn=None) -> None:
        """Save one decision. Pass ``conn`` to keep it in the same transaction as the write it describes."""
        if conn is None:
            with get_conn() as own:
                return self.insert(record, own)
        conn.execute(
            f"INSERT INTO category_decisions ({', '.join(_COLUMNS)}) VALUES ({', '.join('?' * len(_COLUMNS))}) "
            "ON CONFLICT(run_at, id, currency, source) DO UPDATE SET step = excluded.step, "
            "category = excluded.category, sub_category = excluded.sub_category, confidence = excluded.confidence",
            tuple(getattr(record, c) for c in _COLUMNS),
        )

    def undo(self, run_at: str) -> dict:
        """Put back what one run overwrote.

        A row is left alone if the owner has reviewed it, or if something has changed it since the run.
        """
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        restored = kept = 0
        with get_conn() as conn:
            rows = conn.execute(
                "SELECT * FROM category_decisions WHERE run_at = ? AND undone_at IS NULL", (run_at,)).fetchall()
            for d in rows:
                key = (d["id"], d["source"], d["currency"])
                reviewed = conn.execute(
                    "SELECT 1 FROM category_feedback WHERE id = ? AND source = ? AND currency = ?", key).fetchone()
                changed = 0 if reviewed else conn.execute(
                    "UPDATE transactions SET category = ?, sub_category = ?, confidence = ? "
                    "WHERE id = ? AND source = ? AND currency = ? "
                    "AND category IS ? AND sub_category IS ? AND confidence IS ?",
                    (d["previous_category"], d["previous_sub_category"], d["previous_confidence"], *key,
                     d["category"], d["sub_category"], d["confidence"]),
                ).rowcount
                if changed:
                    restored += 1
                    conn.execute(
                        "UPDATE category_decisions SET undone_at = ? "
                        "WHERE run_at = ? AND id = ? AND source = ? AND currency = ?", (now, run_at, *key))
                else:
                    kept += 1
        return {"restored": restored, "left_alone": kept}

    def shadow_summary(self, conn) -> dict | None:
        """How the local steps have done while in shadow, or None before the first shadow run.

        Counts each transaction once, by its latest shadow run. "Right" is against the owner's review, where there is
        one; the owner reviews the category that was written, which favours it a little.
        """
        rows = conn.execute(
            """
            SELECT d.run_at, d.id, d.source, d.currency, d.category, d.sub_category, d.local_step,
                   d.local_category, d.local_sub_category, f.category AS true_category,
                   f.sub_category AS true_sub_category
            FROM category_decisions d
            LEFT JOIN category_feedback f ON f.id = d.id AND f.source = d.source AND f.currency = d.currency
            WHERE d.mode = 'shadow'
            ORDER BY d.run_at
            """
        ).fetchall()
        if not rows:
            return None
        latest = {(r["id"], r["source"], r["currency"]): r for r in rows}.values()
        answered = [r for r in latest if r["local_step"]]
        reviewed = [r for r in answered if r["true_category"] is not None]

        def pair(row, prefix):
            return row[f"{prefix}category"], row[f"{prefix}sub_category"]

        return {
            "since": rows[0]["run_at"],
            "rows": len(latest),
            "local_answered": len(answered),
            "agreed": sum(pair(r, "local_") == pair(r, "") for r in answered),
            "reviewed": len(reviewed),
            "local_right": sum(pair(r, "local_") == pair(r, "true_") for r in reviewed),
            "written_right": sum(pair(r, "") == pair(r, "true_") for r in reviewed),
        }


table = CategoryDecisionsTable()


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("usage: python -m database.transaction.decisions <run_at>")
    print(table.undo(sys.argv[1]))
