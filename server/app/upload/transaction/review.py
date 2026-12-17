"""
upload/transaction/review.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Routes behind the Dashboard's category review page, mounted at /upload/transaction/review.

    GET  /sample?limit=10   a random sample of auto-categorised transactions to check
    GET  /categories        the valid (category, sub_category) pairs, for the correction picker
    POST /                  save one answer: the same pair confirms it, a different pair corrects it
    GET  /stats             how often the model was right, and how many rows are still waiting

The "confirm" button just posts the transaction's current pair back. Whether that counts as a confirmation or a
correction is decided here, against what the model chose the first time, so the page cannot get it wrong.
"""

import logging

from auth import require_upload_token
from config.general import TRANSACTION_SUBCATEGORIES
from database.connection import get_conn
from database.transaction.feedback import table as feedback_table
from database.transaction.lookalikes import is_unique_for_merchant, load_candidates, lookalikes, suggest_category
from database.transaction.similarity import SAME
from fastapi import APIRouter, Depends, HTTPException, Query  # type: ignore
from pydantic import BaseModel  # type: ignore

router = APIRouter()
logger = logging.getLogger(__name__)

SAMPLE_MAX = 50


class ReviewRequest(BaseModel):
    id: str
    source: str
    currency: str
    category: str
    sub_category: str


def _with_hints(items: list[dict]) -> list[dict]:
    """Add ``hint`` to each sampled row: what the owner decided for look-alikes, so the page can ask "use the same?".

    ``hint.suggestion`` is the owner's most common category for transactions like this one (same merchant, similar
    amount), or None. ``hint.unique`` says this merchant has been seen before but never at an amount like this, so a
    suggestion would be a guess. A failure here must never stop the page loading, so the hints are best-effort.
    """
    if not items:
        return items
    try:
        with get_conn(read_only=True) as conn:
            candidates = load_candidates(conn)
        for it in items:
            found = lookalikes(candidates, it)
            it["hint"] = {
                "suggestion": suggest_category(found),
                "unique": is_unique_for_merchant(found),
                "similar": len(found[SAME]),
            }
    except Exception:
        logger.exception("Could not work out category hints")
    return items


@router.get("/sample", dependencies=[Depends(require_upload_token)])
def review_sample(limit: int = Query(10, ge=1, le=SAMPLE_MAX)):
    return {"items": _with_hints(feedback_table.sample(limit))}


@router.get("/categories", dependencies=[Depends(require_upload_token)])
def review_categories():
    return {"categories": {cat: list(subs) for cat, subs in TRANSACTION_SUBCATEGORIES.items()}}


@router.post("", dependencies=[Depends(require_upload_token)])
def review_save(body: ReviewRequest):
    if body.sub_category not in TRANSACTION_SUBCATEGORIES.get(body.category, []):
        raise HTTPException(status_code=400, detail="That category and sub-category do not go together")
    saved = feedback_table.record_review(body.id, body.source, body.currency, body.category, body.sub_category)
    if saved is None:
        raise HTTPException(status_code=404, detail="Transaction not found")
    logger.info("Category review: %s", saved["verdict"])
    return saved


@router.get("/stats", dependencies=[Depends(require_upload_token)])
def review_stats():
    return feedback_table.stats()
