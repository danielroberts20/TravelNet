"""
database/transaction/feedback.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Review feedback on the LLM's transaction categories.

The owner is shown a random sample of auto-categorised transactions on the Dashboard and either confirms the category
or picks a different one. Each answer is one row here, keyed like the transaction itself. Two things then use it:

  * The categorise flow sends the owner's corrections to the model as examples, and answers a merchant the owner has
    already decided on without asking the model at all (see ``known_merchants``).
  * ``stats()`` reports how often the model was right, which is the number to watch when changing the prompt or model.

A row stores only the keys and the category choices, no merchant names or amounts: the transaction row already holds
those. ``original_*`` is what the model chose the first time the owner reviewed that transaction. It is never
overwritten, so changing your mind later still scores the model against its own first guess.

Recording a review also writes the owner's choice onto the transaction (confidence 1.0). The categorise flow only
revisits rows with a confidence of 0.5 or less, so a reviewed row is never overwritten by a later run.
"""

import json
import random
from dataclasses import dataclass
from datetime import datetime, timezone

from database.base import BaseTable
from database.connection import get_conn

VERDICT_CONFIRMED = "confirmed"
VERDICT_CORRECTED = "corrected"

# Rows the model was unsure about are shown this many times more often than confident ones.
LOW_CONFIDENCE_WEIGHT = 4.0
LOW_CONFIDENCE_BELOW = 0.9


@dataclass
class FeedbackRecord:
    id: str
    source: str
    currency: str
    category: str
    sub_category: str
    original_category: str | None = None
    original_sub_category: str | None = None
    original_confidence: float | None = None
    verdict: str = VERDICT_CONFIRMED
    reviewed_at: str | None = None


_DDL = """
    CREATE TABLE IF NOT EXISTS category_feedback (
        id                     TEXT NOT NULL,
        source                 TEXT NOT NULL,
        currency               TEXT NOT NULL,
        category               TEXT NOT NULL,
        sub_category           TEXT NOT NULL,
        original_category      TEXT,
        original_sub_category  TEXT,
        original_confidence    REAL,
        verdict                TEXT NOT NULL CHECK (verdict IN ('confirmed', 'corrected')),
        reviewed_at            TEXT NOT NULL,
        PRIMARY KEY (id, currency, source)
    )
"""

_INDEXES = [
    "CREATE INDEX IF NOT EXISTS idx_feedback_reviewed ON category_feedback(reviewed_at)",
]

# One row per spot check answer, with what it replaced, so it can be undone (database/review/history.py).
_ANSWERS_DDL = """
    CREATE TABLE IF NOT EXISTS category_answers (
        id          INTEGER PRIMARY KEY AUTOINCREMENT,
        tx_id       TEXT NOT NULL,
        source      TEXT NOT NULL,
        currency    TEXT NOT NULL,
        ledger      TEXT NOT NULL,
        created_at  TEXT NOT NULL,
        undone_at   TEXT
    )
"""


def normalise_merchant(value: str | None) -> str:
    """Lower-case and collapse whitespace so 'Uber   *Trip' and 'uber *trip' are the same merchant."""
    return " ".join((value or "").lower().split())


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def weighted_pick(items: list[dict], limit: int, rng=None) -> list[dict]:
    """``limit`` of ``items`` picked at random, rows the model was unsure about (low confidence or Miscellaneous) more often."""
    rng = rng or random

    def weight(item: dict) -> float:
        unsure = (item["confidence"] is not None and item["confidence"] < LOW_CONFIDENCE_BELOW) \
            or item["category"] == "Miscellaneous"
        return LOW_CONFIDENCE_WEIGHT if unsure else 1.0

    # Weighted sampling without replacement (Efraimidis-Spirakis): higher weight, larger key.
    keyed = sorted(items, key=lambda it: rng.random() ** (1.0 / weight(it)), reverse=True)
    return keyed[:max(0, limit)]


def spread_by_category(rows: list[dict], limit: int) -> list[dict]:
    """Up to ``limit`` rows, taken round-robin by category so one noisy category cannot fill every slot."""
    buckets: dict[str, list[dict]] = {}
    for r in rows:
        buckets.setdefault(r["category"], []).append(r)
    picked: list[dict] = []
    while len(picked) < limit and any(buckets.values()):
        for cat in list(buckets):
            if buckets[cat] and len(picked) < limit:
                picked.append(buckets[cat].pop(0))
    return picked


class CategoryFeedbackTable(BaseTable[FeedbackRecord]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute(_DDL)
            conn.execute(_ANSWERS_DDL)
            for idx in _INDEXES:
                conn.execute(idx)

    def insert(self, record: FeedbackRecord) -> None:
        """Upsert one review. The first-seen ``original_*`` values are kept on a repeat review."""
        with get_conn() as conn:
            conn.execute(
                """
                INSERT INTO category_feedback (
                    id, source, currency, category, sub_category,
                    original_category, original_sub_category, original_confidence, verdict, reviewed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id, currency, source) DO UPDATE SET
                    category = excluded.category,
                    sub_category = excluded.sub_category,
                    verdict = excluded.verdict,
                    reviewed_at = excluded.reviewed_at
                """,
                (record.id, record.source, record.currency, record.category, record.sub_category,
                 record.original_category, record.original_sub_category, record.original_confidence,
                 record.verdict, record.reviewed_at or _now()),
            )

    # ------------------------------------------------------------------ recording

    def record_review(self, tx_id: str, source: str, currency: str, category: str, sub_category: str) -> dict | None:
        """Save the owner's answer for one transaction and apply it to the transaction row.

        Returns the stored review, or None if the transaction does not exist. The caller has already checked that
        (category, sub_category) is a valid pair.
        """
        with get_conn() as conn:
            tx = conn.execute(
                "SELECT category, sub_category, confidence FROM transactions WHERE id = ? AND source = ? AND currency = ?",
                (tx_id, source, currency),
            ).fetchone()
            if tx is None:
                return None
            prior = conn.execute(
                "SELECT * FROM category_feedback WHERE id = ? AND source = ? AND currency = ?",
                (tx_id, source, currency),
            ).fetchone()
            if prior is not None:
                original = (prior["original_category"], prior["original_sub_category"], prior["original_confidence"])
            else:
                original = (tx["category"], tx["sub_category"], tx["confidence"])
            same = (category, sub_category) == (original[0], original[1])
            verdict = VERDICT_CONFIRMED if same else VERDICT_CORRECTED
            reviewed_at = _now()
            conn.execute(
                """
                INSERT INTO category_feedback (
                    id, source, currency, category, sub_category,
                    original_category, original_sub_category, original_confidence, verdict, reviewed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id, currency, source) DO UPDATE SET
                    category = excluded.category,
                    sub_category = excluded.sub_category,
                    verdict = excluded.verdict,
                    reviewed_at = excluded.reviewed_at
                """,
                (tx_id, source, currency, category, sub_category, *original, verdict, reviewed_at),
            )
            conn.execute(
                "UPDATE transactions SET category = ?, sub_category = ?, confidence = 1.0 "
                "WHERE id = ? AND source = ? AND currency = ?",
                (category, sub_category, tx_id, source, currency),
            )
            ledger = {
                "table": "transactions", "key": [tx_id, source, currency],
                "before": {"category": tx["category"], "sub_category": tx["sub_category"], "confidence": tx["confidence"]},
                "set": {"category": category, "sub_category": sub_category},
                "feedback_before": dict(prior) if prior else None, "feedback_at": reviewed_at,
            }
            conn.execute(
                "INSERT INTO category_answers (tx_id, source, currency, ledger, created_at) VALUES (?, ?, ?, ?, ?)",
                (tx_id, source, currency, json.dumps(ledger), reviewed_at),
            )
            return {
                "id": tx_id, "source": source, "currency": currency,
                "category": category, "sub_category": sub_category,
                "original_category": original[0], "original_sub_category": original[1],
                "verdict": verdict, "reviewed_at": reviewed_at,
            }

    # ------------------------------------------------------------------ sampling

    def sample(self, limit: int = 10, rng: random.Random | None = None) -> list[dict]:
        """A random sample of auto-categorised transactions the owner has not reviewed yet.

        Rows the model was unsure about (confidence under 0.9, or Miscellaneous) come up more often. Internal
        transfers are left out: their category is fixed by rule, not by the model.
        """
        rng = rng or random
        with get_conn(read_only=True) as conn:
            rows = conn.execute(
                """
                SELECT t.id, t.source, t.currency, t.timestamp, t.amount, t.amount_gbp, t.description, t.merchant,
                       t.payee, t.transaction_type, t.transaction_detail, t.category, t.sub_category, t.confidence
                FROM transactions t
                LEFT JOIN category_feedback f
                       ON f.id = t.id AND f.source = t.source AND f.currency = t.currency
                WHERE f.id IS NULL
                  AND t.is_internal = 0
                  AND t.category IS NOT NULL
                  AND COALESCE(t.state, '') != 'PENDING'
                """
            ).fetchall()
        return weighted_pick([dict(r) for r in rows], limit, rng)

    # ------------------------------------------------------------------ what the flow learns from

    def examples(self, limit: int = 20) -> list[dict]:
        """The owner's corrections (not confirmations), newest first but spread across categories.

        A correction is the useful signal: it is exactly where the model was wrong. Taking them round-robin by
        category keeps one noisy category from filling every slot.
        """
        with get_conn(read_only=True) as conn:
            rows = conn.execute(
                """
                SELECT t.description, t.merchant, t.payee, t.amount, t.currency, t.transaction_type,
                       t.transaction_detail, f.category, f.sub_category
                FROM category_feedback f
                JOIN transactions t ON t.id = f.id AND t.source = f.source AND t.currency = f.currency
                WHERE f.verdict = ?
                ORDER BY f.reviewed_at DESC
                """,
                (VERDICT_CORRECTED,),
            ).fetchall()
        return spread_by_category([dict(r) for r in rows], limit)

    def known_merchants(self) -> dict[tuple[str, int], tuple[str, str]]:
        """Merchants the owner has decided, as {(merchant, sign): (category, sub_category)}.

        Money in and money out are kept apart (sign is -1 or 1) because the right answer can differ, such as
        Friends & Family sent versus received. A merchant the owner has put in two different categories is left
        out: there is no single answer to reuse.
        """
        with get_conn(read_only=True) as conn:
            rows = conn.execute(
                """
                SELECT t.merchant, t.amount, f.category, f.sub_category
                FROM category_feedback f
                JOIN transactions t ON t.id = f.id AND t.source = f.source AND t.currency = f.currency
                WHERE t.merchant IS NOT NULL AND TRIM(t.merchant) != ''
                """
            ).fetchall()
        answers: dict[tuple[str, int], set[tuple[str, str]]] = {}
        for r in rows:
            key = (normalise_merchant(r["merchant"]), -1 if r["amount"] < 0 else 1)
            answers.setdefault(key, set()).add((r["category"], r["sub_category"]))
        return {k: next(iter(v)) for k, v in answers.items() if len(v) == 1}

    # ------------------------------------------------------------------ reporting

    def stats(self) -> dict:
        with get_conn(read_only=True) as conn:
            totals = conn.execute(
                "SELECT COUNT(*) AS reviewed, COALESCE(SUM(verdict = 'confirmed'), 0) AS confirmed, "
                "COALESCE(SUM(verdict = 'corrected'), 0) AS corrected FROM category_feedback"
            ).fetchone()
            by_cat = conn.execute(
                "SELECT original_category AS category, COUNT(*) AS reviewed, SUM(verdict = 'corrected') AS corrected "
                "FROM category_feedback GROUP BY original_category ORDER BY reviewed DESC"
            ).fetchall()
            waiting = conn.execute(
                """
                SELECT COUNT(*) FROM transactions t
                LEFT JOIN category_feedback f ON f.id = t.id AND f.source = t.source AND f.currency = t.currency
                WHERE f.id IS NULL AND t.is_internal = 0 AND t.category IS NOT NULL AND COALESCE(t.state, '') != 'PENDING'
                """
            ).fetchone()[0]
        reviewed = totals["reviewed"]
        return {
            "reviewed": reviewed,
            "confirmed": totals["confirmed"],
            "corrected": totals["corrected"],
            "agreement": round(totals["confirmed"] / reviewed, 3) if reviewed else None,
            "waiting": waiting,
            "by_category": [dict(r) for r in by_cat],
        }


table = CategoryFeedbackTable()
