"""
upload/transaction/spend_notes.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The Dashboard's note editing, mounted at /upload/transaction/spend-notes (the phone's own route is /v1/spend-notes).

    PUT    ""             add or reword a transaction's note; with note_id, reword or pair that note
    DELETE /{note_id}     delete a note (kept in the table, hidden everywhere)

Note text is never logged.
"""
import logging

from auth import require_upload_token
from database.connection import get_conn
from fastapi import APIRouter, Depends, HTTPException  # type: ignore
from pydantic import BaseModel, Field  # type: ignore
from spend_notes import edit

router = APIRouter()
logger = logging.getLogger(__name__)


class NoteRequest(BaseModel):
    description: str = Field(max_length=1000)
    note_id: str | None = None
    id: str | None = None
    source: str | None = None
    currency: str | None = None


def _run(fn, *args, **kwargs):
    try:
        with get_conn() as conn:
            return fn(conn, *args, **kwargs)
    except edit.NoteError as e:
        raise HTTPException(status_code=e.status, detail=e.detail)


@router.put("", dependencies=[Depends(require_upload_token)])
def save_note(body: NoteRequest):
    key = (body.id, body.source, body.currency)
    if any(key) and not all(key):
        raise HTTPException(status_code=400, detail="A transaction needs id, source and currency")
    saved = _run(edit.save, body.description, note_id=body.note_id, tx=key if all(key) else None)
    logger.info("spend-notes: dashboard save created=%s", saved["created"])
    return saved


@router.delete("/{note_id}", dependencies=[Depends(require_upload_token)])
def delete_note(note_id: str):
    _run(edit.delete, note_id)
    logger.info("spend-notes: dashboard delete")
    return {"deleted": True}
