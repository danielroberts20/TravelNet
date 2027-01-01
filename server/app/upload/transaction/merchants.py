"""
upload/transaction/merchants.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Routes behind "Combine merchants" on the Finance hub, mounted at /upload/transaction/merchants.

The logic is in ``database/transaction/merchant_groups.py``.
"""

import logging

from auth import require_upload_token
from database.transaction.merchant_groups import table as merchants
from fastapi import APIRouter, Depends, HTTPException  # type: ignore
from pydantic import BaseModel, Field  # type: ignore

router = APIRouter()
logger = logging.getLogger(__name__)


class GroupRequest(BaseModel):
    name: str = Field(..., max_length=120)
    keys: list[str] = Field(..., max_length=200)


def _save(body: GroupRequest, group_id: int | None = None) -> dict:
    try:
        made = merchants.save(body.name, body.keys, group_id)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    if made is None:
        raise HTTPException(status_code=404, detail="No such combined merchant")
    logger.info("Merchant group %s saved: %s transactions", made["id"], made["transactions"])
    return made


@router.get("/versions", dependencies=[Depends(require_upload_token)])
def versions():
    return merchants.versions()


@router.post("/groups", dependencies=[Depends(require_upload_token)])
def create_group(body: GroupRequest):
    return _save(body)


@router.put("/groups/{group_id}", dependencies=[Depends(require_upload_token)])
def update_group(group_id: int, body: GroupRequest):
    return _save(body, group_id)


@router.delete("/groups/{group_id}", dependencies=[Depends(require_upload_token)])
def delete_group(group_id: int):
    if not merchants.remove(group_id):
        raise HTTPException(status_code=404, detail="No such combined merchant")
    logger.info("Merchant group %s removed", group_id)
    return {"removed": group_id}
