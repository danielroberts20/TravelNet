"""
database/review/category_scan.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Tops up the category spot check: raises ``category_check`` items (domain ``finance``) from a weighted random sample of
transactions the model categorised and the owner has not reviewed.

It never raises more than ``limit`` open items in all (default 10), skips a transaction that already has any queue item
(open, dismissed or resolved), closes open items whose transaction has been reviewed elsewhere (the Categories page) or no
longer exists, and explains each new item as it goes. Run it from the Finance Review tab's "Pull a category sample" button
(POST /upload/review-queue/scan/categories); no schedule calls it.
"""

import logging
import random
from datetime import datetime, timezone

from database.connection import get_conn
from database.review.category_check import DOMAIN, KIND, ref_key
from database.review.queue import STATUS_RESOLVED, table as queue
from database.transaction.feedback import weighted_pick

logger = logging.getLogger(__name__)

DEFAULT_LIMIT = 10
MAX_LIMIT = 25


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _close_stale(conn) -> int:
    cur = conn.execute(
        """
        UPDATE review_queue SET status = ?, resolution = 'checked elsewhere or removed', resolved_at = ?
        WHERE domain = ? AND kind = ? AND status = 'open'
          AND (NOT EXISTS (SELECT 1 FROM transactions t WHERE t.source || '|' || t.currency || '|' || t.id = review_queue.ref_key)
               OR EXISTS (SELECT 1 FROM category_feedback f WHERE f.source || '|' || f.currency || '|' || f.id = review_queue.ref_key))
        """, (STATUS_RESOLVED, _now(), DOMAIN, KIND))
    return cur.rowcount


def raise_sample(conn, limit: int = DEFAULT_LIMIT, rng: random.Random | None = None) -> dict:
    limit = max(1, min(int(limit), MAX_LIMIT))
    closed = _close_stale(conn)
    open_now = conn.execute("SELECT COUNT(*) FROM review_queue WHERE domain = ? AND kind = ? AND status = 'open'", (DOMAIN, KIND)).fetchone()[0]
    want = limit - open_now
    if want <= 0:
        return {"raised": 0, "closed": closed, "open": open_now}
    rows = conn.execute(
        """
        SELECT t.id, t.source, t.currency, t.timestamp, t.amount, t.description, t.merchant, t.payee, t.category, t.sub_category, t.confidence
        FROM transactions t
        LEFT JOIN category_feedback f ON f.id = t.id AND f.source = t.source AND f.currency = t.currency
        WHERE f.id IS NULL AND t.is_internal = 0 AND t.category IS NOT NULL AND COALESCE(t.state, '') != 'PENDING'
          AND NOT EXISTS (SELECT 1 FROM review_queue q WHERE q.domain = ? AND q.kind = ?
                          AND q.ref_key = t.source || '|' || t.currency || '|' || t.id)
        """, (DOMAIN, KIND)).fetchall()
    raised = 0
    for r in weighted_pick([dict(x) for x in rows], want, rng):
        title = f"Check category: {r['merchant'] or r['payee'] or r['description'] or 'transaction'} ({r['category']} / {r['sub_category']})"
        item = queue.add(DOMAIN, KIND, ref_key(r["source"], r["currency"], r["id"]), title[:200],
                         {"id": r["id"], "source": r["source"], "currency": r["currency"], "amount": r["amount"],
                          "timestamp": r["timestamp"], "category": r["category"], "sub_category": r["sub_category"]}, conn=conn)
        if item is not None:
            raised += 1
            try:
                from database.review import service
                service.annotate(conn, item)
            except Exception:
                logger.warning("Could not explain review item %s", item, exc_info=True)
    return {"raised": raised, "closed": closed, "open": open_now + raised}


def scan(limit: int = DEFAULT_LIMIT) -> dict:
    with get_conn() as conn:
        return raise_sample(conn, limit)
