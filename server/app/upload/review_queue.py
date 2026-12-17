"""
upload/review_queue.py
~~~~~~~~~~~~~~~~~~~~~~
Routes behind the hubs' Review tabs, mounted at /upload/review-queue.

    GET  ?domain=&kind=&status=open&limit=&offset=   list items (status "all" lists every state)
    GET  /counts                                      open items per domain and kind
    POST /{id}/resolve   body {"resolution": "..."}   the owner dealt with it
    POST /{id}/dismiss   body {"resolution": "..."}   not a problem; the finder will not raise it again
    POST /{id}/reopen                                  put a closed item back
    POST /scan/location                                run the Location finders now (unnamed places, GPS jumps)
    POST /scan/health                                  run the Health finders now (implausible heart rate, overlapping sleep)

Items are raised by finders (flows and routes) through ``database.review.queue``, never through these routes.
"""

import logging

from auth import require_upload_token
from database.review import health_scan, location_scan
from database.review.queue import DOMAINS, STATUS_DISMISSED, STATUS_RESOLVED, table as queue
from fastapi import APIRouter, Depends, HTTPException, Query  # type: ignore
from pydantic import BaseModel  # type: ignore

router = APIRouter()
logger = logging.getLogger(__name__)

STATUSES = ("open", "resolved", "dismissed", "all")


class CloseRequest(BaseModel):
    resolution: str | None = None


@router.get("", dependencies=[Depends(require_upload_token)])
def list_items(
    domain: str | None = Query(None),
    kind: str | None = Query(None, max_length=64),
    status: str = Query("open"),
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0),
):
    if domain is not None and domain not in DOMAINS:
        raise HTTPException(status_code=400, detail=f"domain must be one of {', '.join(DOMAINS)}")
    if status not in STATUSES:
        raise HTTPException(status_code=400, detail=f"status must be one of {', '.join(STATUSES)}")
    return {"items": queue.list(domain, kind, None if status == "all" else status, limit, offset)}


@router.get("/counts", dependencies=[Depends(require_upload_token)])
def counts():
    return queue.counts()


def _close(item_id: int, status: str, body: CloseRequest):
    item = queue.close(item_id, status, (body.resolution or "").strip()[:500] or None)
    if item is None:
        raise HTTPException(status_code=404, detail="No such review item")
    logger.info("Review item %s: %s %s", item_id, item["kind"], status)
    return item


@router.post("/{item_id}/resolve", dependencies=[Depends(require_upload_token)])
def resolve(item_id: int, body: CloseRequest | None = None):
    return _close(item_id, STATUS_RESOLVED, body or CloseRequest())


@router.post("/{item_id}/dismiss", dependencies=[Depends(require_upload_token)])
def dismiss(item_id: int, body: CloseRequest | None = None):
    return _close(item_id, STATUS_DISMISSED, body or CloseRequest())


@router.post("/{item_id}/reopen", dependencies=[Depends(require_upload_token)])
def reopen(item_id: int):
    item = queue.reopen(item_id)
    if item is None:
        raise HTTPException(status_code=404, detail="No such review item")
    return item


@router.post("/scan/{domain}", dependencies=[Depends(require_upload_token)])
def scan(domain: str):
    """Run a domain's finders on demand. Finance raises items as it categorises, so only Location and Health have a scan."""
    if domain == "location":
        return location_scan.scan()
    if domain == "health":
        return health_scan.scan()
    raise HTTPException(status_code=400, detail="Only the location and health scans exist")
