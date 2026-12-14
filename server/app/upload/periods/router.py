"""
upload/periods/router.py
~~~~~~~~~~~~~~~~~~~~~~~~
Read-only view of the periods table for clients that cannot read the database (the Dashboard, later the web build).

  GET /upload/periods   {"current": {...}, "periods": [{...}, ...]}   oldest first; `current` is null with no period

Auth is the upload token, as for the other Dashboard read routes. Trevor reads the table directly instead.
"""
from dataclasses import asdict

from fastapi import APIRouter, Depends  # type: ignore

from auth import require_upload_token
from database.periods import accessor

router = APIRouter(dependencies=[Depends(require_upload_token)])


@router.get("")
def get_periods():
    periods = accessor.list_periods()          # opens its own read-only connection; falls back to the setting
    current = accessor.get_current_period()
    return {"current": asdict(current) if current else None, "periods": [asdict(p) for p in periods]}
