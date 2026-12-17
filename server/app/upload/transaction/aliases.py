"""
upload/transaction/aliases.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Routes behind the Finance hub's "Names and places" tab, mounted at /upload/transaction/aliases.

    GET    ""                      every rule, with how many transactions it named
    POST   /preview                what a rule made from this transaction would match (saves nothing)
    POST   ""                      make a rule from this transaction and apply it (apply=false to only save it)
    DELETE /{rule_id}              remove a rule and the names it applied
    POST   /apply                  run every rule over all transactions again (new rows, edited rules)
    PUT    /annotation             name or place this one transaction only
    POST   /annotation/clear       remove the name and place from this one transaction
    GET    /similar?id=&source=&currency=   how many look-alikes a transaction has, and the names they were given

A rule needs a friendly name, a known place, or both. A sub-place must belong to the known place it is sent with.
"""

import logging

from auth import require_upload_token
from database.connection import get_conn
from database.transaction.aliases import table as aliases
from fastapi import APIRouter, Depends, HTTPException, Query  # type: ignore
from pydantic import BaseModel, Field  # type: ignore

router = APIRouter()
logger = logging.getLogger(__name__)

NAME_MAX = 120


class TxKey(BaseModel):
    id: str
    source: str
    currency: str


class PreviewRequest(TxKey):
    tol_pct: float | None = Field(None, ge=0, le=1)
    tol_abs: float | None = Field(None, ge=0)


class RuleRequest(PreviewRequest):
    friendly_name: str | None = Field(None, max_length=NAME_MAX)
    known_place_id: int | None = None
    sub_place_id: int | None = None
    apply: bool = True


class AnnotationRequest(TxKey):
    display_name: str | None = Field(None, max_length=NAME_MAX)
    known_place_id: int | None = None
    sub_place_id: int | None = None


def _check_names_and_places(name: str | None, known_place_id: int | None, sub_place_id: int | None) -> str | None:
    """Validate the owner's choices; returns the cleaned name. Raises 400 on anything that does not fit together."""
    name = (name or "").strip() or None
    if name is None and known_place_id is None:
        raise HTTPException(status_code=400, detail="Give a friendly name, a known place, or both")
    if sub_place_id is not None and known_place_id is None:
        raise HTTPException(status_code=400, detail="A sub-place needs its known place")
    with get_conn(read_only=True) as conn:
        if known_place_id is not None and not conn.execute(
            "SELECT 1 FROM known_places WHERE id = ?", (known_place_id,)
        ).fetchone():
            raise HTTPException(status_code=400, detail="Unknown known place")
        if sub_place_id is not None and not conn.execute(
            "SELECT 1 FROM sub_places WHERE id = ? AND known_place_id = ?", (sub_place_id, known_place_id)
        ).fetchone():
            raise HTTPException(status_code=400, detail="That sub-place does not belong to that known place")
    return name


@router.get("", dependencies=[Depends(require_upload_token)])
def list_rules():
    return {"rules": aliases.list_rules()}


@router.post("/preview", dependencies=[Depends(require_upload_token)])
def preview(body: PreviewRequest):
    result = aliases.preview(body.id, body.source, body.currency, tol_pct=body.tol_pct, tol_abs=body.tol_abs)
    if result is None:
        raise HTTPException(status_code=404, detail="Transaction not found")
    return result


@router.post("", dependencies=[Depends(require_upload_token)])
def create_rule(body: RuleRequest):
    name = _check_names_and_places(body.friendly_name, body.known_place_id, body.sub_place_id)
    try:
        made = aliases.create_rule(
            body.id, body.source, body.currency, friendly_name=name, known_place_id=body.known_place_id,
            sub_place_id=body.sub_place_id, apply=body.apply, tol_pct=body.tol_pct, tol_abs=body.tol_abs,
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    if made is None:
        raise HTTPException(status_code=404, detail="Transaction not found")
    logger.info("Alias rule %s made: %s applied, %s flagged", made["id"], made["applied"], made["flagged"])
    return made


@router.delete("/{rule_id}", dependencies=[Depends(require_upload_token)])
def delete_rule(rule_id: int):
    result = aliases.remove_rule(rule_id)
    if result is None:
        raise HTTPException(status_code=404, detail="No such rule")
    logger.info("Alias rule %s removed (%s names undone)", rule_id, result["removed_annotations"])
    return result


@router.post("/apply", dependencies=[Depends(require_upload_token)])
def apply_all():
    return aliases.apply_rules()


@router.put("/annotation", dependencies=[Depends(require_upload_token)])
def set_annotation(body: AnnotationRequest):
    name = _check_names_and_places(body.display_name, body.known_place_id, body.sub_place_id)
    saved = aliases.set_manual(body.id, body.source, body.currency, display_name=name,
                               known_place_id=body.known_place_id, sub_place_id=body.sub_place_id)
    if saved is None:
        raise HTTPException(status_code=404, detail="Transaction not found")
    return saved


@router.post("/annotation/clear", dependencies=[Depends(require_upload_token)])
def clear_annotation(body: TxKey):
    return {"cleared": aliases.clear(body.id, body.source, body.currency)}


@router.get("/similar", dependencies=[Depends(require_upload_token)])
def similar(id: str = Query(...), source: str = Query(...), currency: str = Query(...)):
    result = aliases.similar(id, source, currency)
    if result is None:
        raise HTTPException(status_code=404, detail="Transaction not found")
    return result
