"""
Journal management API used by the Dashboard's Journal page (upload-token auth,
mounted under /upload/journal alongside the capture endpoints).

  GET    /days?mode=gaps|all     day cards (default: days still missing an entry)
  GET    /days/{day}             one day's detail: map track, places, spend, photos, entries
  GET    /days/{day}/brief       the factual day brief for the interviewer (timeline, unusual spending, ...)
  GET    /entries                list / search / filter
  PATCH  /entries/{id}           edit text, rating, energy, tags, and the days it covers (covers_start / covers_end)
  DELETE /entries/{id}
  PUT    /days/{day}/lock        lock a day against journal changes (only days before today); DELETE unlocks it. A
                                 locked day refuses edits, re-dating and deletes of entries covering it, and new entries
  POST   /sync                   push every entry to Trevor (full reconcile)
  GET    /export?format=json|md
"""

import logging
from datetime import date, datetime, timezone
from typing import Optional

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, Response  # type: ignore
from pydantic import BaseModel, Field  # type: ignore

import config.general as cfg
from auth import require_upload_token
from database.connection import get_conn
from database.periods.accessor import first_period_start
from database.journal import locks, manage
from database.journal.enrich import latest_timezone
from database.journal.sync import push_entry_ids, reconcile_all

router = APIRouter(dependencies=[Depends(require_upload_token)])
logger = logging.getLogger(__name__)


def _parse_day(day: str) -> date:
    try:
        return date.fromisoformat(day)
    except ValueError:
        raise HTTPException(status_code=400, detail="day must be YYYY-MM-DD")


@router.get("/days")
def get_days(mode: str = Query("gaps", pattern="^(gaps|all)$")):
    with get_conn(read_only=True) as conn:
        today = datetime.now(timezone.utc).astimezone(latest_timezone(conn)).date()
        record_start = first_period_start(conn)     # the first period's start: the record, not just the current trip
        days = [] if record_start is None else manage.list_days(
            conn, mode, today, record_start.date(), cfg.JOURNAL_RETRO_COUNT_DAYS)
    return {"mode": mode, "count": len(days), "days": days}


@router.get("/days/{day}")
def get_day(day: str):
    _parse_day(day)
    with get_conn(read_only=True) as conn:
        return manage.day_detail(conn, day)


@router.put("/days/{day}/lock")
def lock_day(day: str):
    d = _parse_day(day)
    with get_conn() as conn:
        today = datetime.now(timezone.utc).astimezone(latest_timezone(conn)).date()
        if d >= today:
            raise HTTPException(status_code=400, detail="Only days before today can be locked")
        locks.set_lock(conn, day, True)
    return {"day": day, "locked": True}


@router.delete("/days/{day}/lock")
def unlock_day(day: str):
    _parse_day(day)
    with get_conn() as conn:
        locks.set_lock(conn, day, False)
    return {"day": day, "locked": False}


@router.get("/days/{day}/brief")
def get_day_brief(day: str):
    """What TravelNet can work out about the day (local-time timeline, place familiarity, unusual
    spending, body vs normal): the factual brief the journal interviewer and drafts start from."""
    _parse_day(day)
    from database.journal.brief import build_brief
    with get_conn(read_only=True) as conn:
        return build_brief(conn, day)


@router.get("/style")
def get_style_rules():
    """Style rules learned from how the user edits drafts (recurring corrections only; see database.journal.style)."""
    from database.journal.style import style_rules
    with get_conn(read_only=True) as conn:
        rules, n = style_rules(conn)
    return {"rules": rules, "drafts_analysed": n}


@router.get("/entries")
def get_entries(q: Optional[str] = None, provenance: Optional[str] = None, source: Optional[str] = None,
                date_from: Optional[str] = None, date_to: Optional[str] = None,
                limit: int = 50, offset: int = 0):
    for d in (date_from, date_to):
        if d:
            _parse_day(d)
    with get_conn(read_only=True) as conn:
        return manage.list_entries(conn, q, provenance, source, date_from, date_to, limit, offset)


class EntryUpdate(BaseModel):
    text: Optional[str] = Field(default=None, max_length=50000)
    rating: Optional[int] = None
    energy: Optional[int] = None
    tags: Optional[str] = None
    covers_start: Optional[str] = None     # YYYY-MM-DD: the first day the entry is about
    covers_end: Optional[str] = None       # YYYY-MM-DD: the last day (omit with covers_start to keep its length)


def _after_dates(ids: list[str], days: list[str]) -> None:
    """Re-dating changes which days count as journalled: refresh daily_summary for the old and new days, then Trevor."""
    from scheduled_tasks.daily_summary.journal import refresh_journal_days
    try:
        refresh_journal_days(days)
    except Exception as e:
        logger.error("daily_summary journal refresh failed after re-dating: %s", e)
    push_entry_ids(ids)


@router.patch("/entries/{entry_id}")
def patch_entry(entry_id: str, body: EntryUpdate, background_tasks: BackgroundTasks):
    fields = body.model_dump(exclude_unset=True)
    date_fields = {k: fields.pop(k) for k in manage.DATE_FIELDS if k in fields}
    if any(v is None for v in date_fields.values()):
        raise HTTPException(status_code=400, detail="covers_start and covers_end cannot be empty")
    changed = None
    with get_conn() as conn:
        row = manage.get_entry(conn, entry_id)
        if row is None:
            raise HTTPException(status_code=404, detail="Entry not found")
        try:
            locks.check_entry(conn, row)
            if date_fields:
                changed = manage.change_dates(conn, row, date_fields)
            if fields or not date_fields:
                manage.update_entry(conn, entry_id, fields)
        except locks.DayLocked as e:
            raise HTTPException(status_code=423, detail=str(e))
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
    if changed:
        background_tasks.add_task(_after_dates, [entry_id], sorted(set(changed["old_days"]) | set(changed["new_days"])))
        return {"status": "success", "id": entry_id, **{k: changed[k] for k in ("covers_start", "covers_end", "provenance", "lag_days", "source")}}
    background_tasks.add_task(push_entry_ids, [entry_id])     # Trevor re-embeds if the text changed
    return {"status": "success", "id": entry_id}


class TrevorVisibility(BaseModel):
    visible: bool


@router.put("/entries/{entry_id}/trevor")
def set_entry_trevor(entry_id: str, body: TrevorVisibility, background_tasks: BackgroundTasks):
    """Hide an entry from Trevor (or show it again). Hidden entries are absent from Trevor's SQL view `journal_visible`,
    from its search index and from the day briefs. Works on locked days: it changes who can read, not the entry."""
    with get_conn() as conn:
        if not manage.set_trevor_visible(conn, entry_id, body.visible):
            raise HTTPException(status_code=404, detail="Entry not found")
    background_tasks.add_task(push_entry_ids, [entry_id])     # adds it to Trevor's index, or drops it
    return {"status": "success", "id": entry_id, "trevor_visible": body.visible}


def _after_delete(days: list[str]) -> None:
    from scheduled_tasks.daily_summary.journal import refresh_journal_days
    try:
        refresh_journal_days(days)
    except Exception as e:
        logger.error("daily_summary journal refresh failed after delete: %s", e)
    reconcile_all()      # drops the deleted document from Trevor


@router.delete("/entries/{entry_id}")
def remove_entry(entry_id: str, background_tasks: BackgroundTasks):
    from datetime import timedelta
    with get_conn() as conn:
        row = manage.get_entry(conn, entry_id)
        if row is None:
            raise HTTPException(status_code=404, detail="Entry not found")
        try:
            locks.check_entry(conn, row)
        except locks.DayLocked as e:
            raise HTTPException(status_code=423, detail=str(e))
        s = date.fromisoformat(row["covers_start"] or row["local_date"])
        e = date.fromisoformat(row["covers_end"] or row["local_date"])
        days = [(s + timedelta(days=i)).isoformat() for i in range((e - s).days + 1)]
        manage.delete_entry(conn, entry_id)
    background_tasks.add_task(_after_delete, days)
    return {"status": "success", "id": entry_id}


@router.post("/sync")
def sync_all(background_tasks: BackgroundTasks):
    with get_conn(read_only=True) as conn:
        n = conn.execute("SELECT COUNT(*) FROM journal_entries").fetchone()[0]
    background_tasks.add_task(reconcile_all)
    return {"status": "accepted", "entries": n}


@router.get("/export")
def export(format: str = Query("json", pattern="^(json|md)$")):
    with get_conn(read_only=True) as conn:
        content, media_type, filename = manage.export_entries(conn, format)
    return Response(content=content, media_type=media_type,
                    headers={"Content-Disposition": f'attachment; filename="{filename}"'})
