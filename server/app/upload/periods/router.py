"""
upload/periods/router.py
~~~~~~~~~~~~~~~~~~~~~~~~
Read-only view of the periods table for clients that cannot read the database (the Dashboard, later the web build).

  GET /upload/periods                {"current": {...}, "periods": [{...}, ...]}   oldest first; `current` is null with no period
  GET /upload/periods/capture-policy {"mode", "policy": {...}, "period_id"}   what the current period expects of each source

Auth is the upload token, as for the other Dashboard read routes. Trevor reads the table directly instead.
"""
from dataclasses import asdict

from fastapi import APIRouter, Depends  # type: ignore

from auth import require_upload_token
from database.periods import accessor
from database.periods.capture import capture_policy_for

router = APIRouter(dependencies=[Depends(require_upload_token)])


@router.get("")
def get_periods():
    periods = accessor.list_periods()          # opens its own read-only connection; falls back to the setting
    current = accessor.get_current_period()
    return {"current": asdict(current) if current else None, "periods": [asdict(p) for p in periods]}


@router.get("/capture-policy")
def get_capture_policy():
    """The current period's capture mode and what each source is expected to do: a Shortcut or the Dashboard may read it."""
    policy = capture_policy_for()
    period = accessor.get_current_period()
    return {"mode": policy.mode, "policy": policy.as_dict(), "period_id": period.id if period else None}
