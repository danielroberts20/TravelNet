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
from database.transaction.feedback import table as feedback_table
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


@router.get("/sample", dependencies=[Depends(require_upload_token)])
def review_sample(limit: int = Query(10, ge=1, le=SAMPLE_MAX)):
    return {"items": feedback_table.sample(limit)}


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
