from datetime import datetime
import io
import logging
from pydantic import BaseModel, ValidationError

from fastapi import APIRouter, Query, UploadFile, File, HTTPException, status, Depends, BackgroundTasks  # type: ignore
from config.general import LOCATION_SHORTCUTS_BACKUP_DIR
from auth import require_phone_token, verify_overland_token
from database.location.overland.table import table as overland_table
from models.telemetry import OverlandPayload
from upload.location.shortcuts import input_csv
from upload.location.overland.backup import append_to_daily_buffer, log_previous_day_backup
from triggers import location_change
from auth import require_upload_token
from database.connection import get_conn
from database.ml import travel_log
from database.review import ml_journey_mode, service

router = APIRouter()
logger = logging.getLogger(__name__)


@router.post("/shortcut", dependencies=[Depends(require_phone_token)])
async def upload_csv(
        file: UploadFile = File(...),
        background_tasks: BackgroundTasks = None,
):
    """Accept a Shortcuts CSV location export, save a local backup, and queue processing."""
    if not file.filename.endswith(".csv"):
        raise HTTPException(status_code=400, detail="File must be a CSV")

    contents = await file.read()

    decoded = contents.decode("utf-8")
    now = datetime.now()
    backup_path = LOCATION_SHORTCUTS_BACKUP_DIR / f"{now.strftime('%Y-%m-%d')}.csv"
    file_exists = backup_path.exists()
    with open(backup_path, "a") as f:
        if file_exists:
            # Strip header row on subsequent appends to keep a single header per daily file
            lines = decoded.splitlines(keepends=True)
            f.writelines(lines[1:])
        else:
            f.write(decoded)

    csv_file = io.StringIO(decoded)
    background_tasks.add_task(input_csv, csv_file)
    background_tasks.add_task(log_previous_day_backup)

    return {
        "status": "success"
    }


@router.post(
    "/overland",
    status_code=status.HTTP_200_OK,
    dependencies=[Depends(verify_overland_token)],
)
async def upload_overland(
    payload: OverlandPayload,
    background_tasks: BackgroundTasks,
):
    visits = [f for f in payload.locations if f.properties.is_visit]
    points = [f for f in payload.locations if not f.properties.is_visit]

    if visits:
        logger.important(f"Received {len(visits)} visit events in Overland payload.")
        for visit in visits:
            logger.important(f"""Arrival: {visit.properties.arrival_time}
            Departure: {visit.properties.departure_time}
            Coordinates ([lon,lat]): {visit.geometry.coordinates}""")

    if points:
        point_payload = OverlandPayload(locations=points)
        background_tasks.add_task(append_to_daily_buffer, point_payload)
        background_tasks.add_task(overland_table.insert_payload, point_payload)

    background_tasks.add_task(location_change.run)
    return {"result": "ok"}


@router.post(
    "/discard",
    status_code=status.HTTP_200_OK,
    dependencies=[Depends(verify_overland_token)],
)
async def discard_overland():
    """Accept and silently discard an Overland payload (used for testing/muting)."""
    return {"result": "ok"}


class JourneyLabel(BaseModel):
    start_ts: str
    end_ts: str
    mode: str
    modes: list[str] | None = None


@router.get("/journeys", dependencies=[Depends(require_upload_token)])
def journeys_day(date: str | None = Query(None, pattern=r"^\d{4}-\d{2}-\d{2}$")):
    """The travel log: one day's journeys (the latest with any, when no date is given)."""
    with get_conn() as conn:
        try:
            return travel_log.day(conn, date)
        except ValueError:
            raise HTTPException(status_code=400, detail="no such date")


@router.post("/journeys/label", dependencies=[Depends(require_upload_token)])
def journey_label(body: JourneyLabel):
    """Say how a journey was travelled. Goes through its review card, so it can be undone."""
    with get_conn() as conn:
        try:
            out = ml_journey_mode.label(conn, body.start_ts, body.end_ts, body.mode, body.modes)
        except service.NotFound as exc:
            raise HTTPException(status_code=404, detail=str(exc))
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc))
    logger.info("Journey labelled from the travel log: review action %s", out["action_id"])
    return {"action_id": out["action_id"]}
