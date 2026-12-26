from datetime import datetime, timezone
import json
import logging
from typing import Any, Literal
from database.location.geocoding import get_place_id
from database.connection import get_conn
from config.editable import get_editable, get_value, coerce_value
from fastapi import APIRouter, Query, HTTPException, Body, Depends  # type: ignore
from fastapi.responses import Response  # type: ignore
import socket as _socket

from auth import require_compute_or_upload_token, require_phone_token, require_trevor_token, require_upload_token, require_watchdog_read
from database.exchange.fx import get_api_usage
from health_gaps import events as health_gap_events
from database.location.gap_annotations.table import table as gap_annotations_table, GapAnnotationRecord
from metadata.system import get_db_stats, get_pending_digest_count, get_uptime, read_last_lines_efficient
from metadata.uploads import get_fx_latest_date, get_last_uploads, get_last_watchdog_heartbeat, get_row_counts
from metadata.backups import get_local_backups, get_remote_backups
from config.general import (
    GAP_ANNOTATION_TOLERANCE_MINUTES, LOG_FILE, OVERRIDES_PATH, STALE_DAYS, STALE_DAYS_FX, STALE_DAYS_REVOLUT,
    STALE_DAYS_WISE, STALE_DAYS_COMMBANK,
)
from config.settings import settings
from notifications import send_notification
from pydantic import BaseModel, Field  # type: ignore
from datetime import datetime
from zoneinfo import ZoneInfo

from scheduled_tasks.update_timezone import update_timezones_flow


router = APIRouter()
logger = logging.getLogger(__name__)

def _push_to_pico(payload: dict) -> bool:
    """Send a UDP push message to the Pico display. Non-fatal on failure."""
    try:
        data = json.dumps(payload).encode()
        sock = _socket.socket(_socket.AF_INET, _socket.SOCK_DGRAM)
        sock.sendto(data, (settings.pico_ip, settings.pico_udp_port))
        sock.close()
        logger.info(f"Pico push sent: {payload}")
        return True
    except Exception as e:
        logger.warning(f"Pico push failed (non-fatal): {e}")
        return False


class DisplayMessageRequest(BaseModel):
    text: str

@router.post("/display/message", dependencies=[Depends(require_phone_token)])
def push_display_message(body: DisplayMessageRequest):
    """Push a short message to the home Pico display (from Dan, anywhere in world)."""
    text = body.text.strip()
    if not text:
        raise HTTPException(status_code=400, detail="text cannot be empty")
    if len(text) > 200:
        raise HTTPException(status_code=400, detail="text must be ≤200 characters")
    sent = _push_to_pico({"type": "message", "text": text})
    if not sent:
        raise HTTPException(status_code=503, detail="Could not reach Pico display")
    return {"status": "sent", "text": text}
    

@router.get("/logs", dependencies=[Depends(require_upload_token)])
def get_logs(lines: int = Query(200, ge=1, le=1000)):
    """Return the last `lines` lines of the main server log file."""
    logs = read_last_lines_efficient(LOG_FILE, n=lines)
    return Response(content=logs, media_type="text/plain")


@router.get("/watchdog", dependencies=[Depends(require_watchdog_read)])
def get_watchdog():
    import os
    BREAK_FILE = "/app/BREAK_WATCHDOG"
    if os.path.exists(BREAK_FILE):
        raise HTTPException(status_code=500, detail="break mode active")
    
    return {
        "status": "ok",
        "uptime": get_uptime()
    }


@router.get("/system-status", dependencies=[Depends(require_watchdog_read)])
def get_system_status():
    """The "System OK?" read: every source's last-seen against its own cadence (ok / amber / red)."""
    from metadata.system_status import build_status
    return build_status()


@router.get("/trevor-insights", dependencies=[Depends(require_trevor_token)])
def get_trevor_insights():
    """The master switch, per-feature toggles and monthly limits for Trevor-powered insights (Trevor reads this)."""
    from metadata.trevor_insights import insights_state
    return insights_state()


@router.get("/readiness", dependencies=[Depends(require_watchdog_read)])
def get_readiness_endpoint():
    """Host/DB readiness for the Watchdog. Always 200 when the API is up: the Watchdog
    must alert on `ready: false`, never power-cycle (liveness stays /metadata/watchdog)."""
    from metadata.readiness import get_readiness
    return get_readiness()


@router.get("/openai-budget", dependencies=[Depends(require_upload_token)])
def get_openai_budget():
    """Estimated remaining OpenAI credit (see openai_budget.py). Private route; {"configured": false} when unset."""
    from openai_budget import get_budget
    return get_budget()


class CreditUpdate(BaseModel):
    mode: Literal["set", "topup"]
    amount: float = Field(ge=0, le=10000, allow_inf_nan=False)


@router.post("/openai-budget", dependencies=[Depends(require_upload_token)])
def post_openai_budget(update: CreditUpdate):
    """Enter the balance shown on the OpenAI billing page, or add a top-up to it. Returns the fresh estimate."""
    from openai_budget import BudgetError, save_balance
    if update.mode == "topup" and update.amount <= 0:
        raise HTTPException(status_code=400, detail="A top-up must be more than zero")
    try:
        return save_balance(update.mode, round(update.amount, 2))
    except BudgetError as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.get("/status")
def get_status():
    return {
        "uptime": get_uptime(),
        "db": get_db_stats(),
        "last_upload": get_last_uploads(),
        "last_watchdog_heartbeat": get_last_watchdog_heartbeat(),
        "row_counts": get_row_counts(),
        "fx_latest_date": get_fx_latest_date(),
        "fx_api_usage": get_api_usage("exchangerate.host"),
        "pending_digest_records": get_pending_digest_count(),
        "generated_at": datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
    }


class ConfigUpdate(BaseModel):
    """Request body for updating a single editable config key."""

    key: str
    value: Any


@router.get("/config", dependencies=[Depends(require_upload_token)])
def get_config():
    """Return all registered editable config values, including override status."""
    editable = get_editable()
    overrides = {}
    if OVERRIDES_PATH.exists():
        try:
            with open(OVERRIDES_PATH) as f:
                overrides = json.load(f)
        except Exception as exc:
            logger.error("Failed to read config overrides file: %s", exc)
            raise HTTPException(status_code=500, detail="Config overrides file is corrupt or unreadable")
    result = {}
    for key, entry in editable.items():
        result[key] = {
            "value":       entry["value"],
            "default":     entry["default"],
            "overridden":  key in overrides,
            "description": entry["description"],
            "group":       entry["group"],
            "type":        entry["type"],
            "module":      entry["module"],
        }
    return result


@router.post("/config", dependencies=[Depends(require_upload_token)])
def update_config(update: ConfigUpdate):
    """Persist a config override to config_overrides.json (requires server restart to apply)."""
    editable = get_editable()
    if update.key not in editable:
        raise HTTPException(status_code=400, detail=f"Key '{update.key}' is not editable")

    overrides = {}
    if OVERRIDES_PATH.exists():
        try:
            with open(OVERRIDES_PATH) as f:
                overrides = json.load(f)
        except Exception as exc:
            logger.error("Failed to read config overrides file: %s", exc)
            raise HTTPException(status_code=500, detail="Config overrides file is corrupt or unreadable")

    old_value = overrides.get(update.key, editable[update.key]["default"])
    default_value = editable[update.key]["default"]
    type_str = editable[update.key]["type"]
    try:
        coerced = coerce_value(update.value, type_str)
    except ValueError as e:
        raise HTTPException(status_code=422, detail=str(e))
    overrides[update.key] = coerced

    tmp = OVERRIDES_PATH.with_suffix(".tmp")
    with open(tmp, "w") as f:
        json.dump(overrides, f, indent=2, default=str)
    tmp.replace(OVERRIDES_PATH)

    logger.info(f"Config updated: {update.key} | {old_value!r} → {coerced!r} (default={default_value!r})")
    return {"message": f"'{update.key}' saved. Restart the server to apply."}


@router.delete("/config/{key}", dependencies=[Depends(require_upload_token)])
def reset_config(key: str):
    """Remove a config override for key, restoring its default value on next restart."""
    if not OVERRIDES_PATH.exists():
        raise HTTPException(status_code=404, detail="No overrides file found")
    with open(OVERRIDES_PATH) as f:
        overrides = json.load(f)
    if key not in overrides:
        raise HTTPException(status_code=404, detail=f"Key '{key}' has no override")
    del overrides[key]
    tmp = OVERRIDES_PATH.with_suffix(".tmp")
    with open(tmp, "w") as f:
        json.dump(overrides, f, indent=2, default=str)
    tmp.replace(OVERRIDES_PATH)
    logger.info(f"Config reset to default: {key}")
    return {"message": f"'{key}' reset to default. Restart the server to apply."}


@router.get("/backups", dependencies=[Depends(require_upload_token)])
def get_backups():
    """Return latest local and remote (Cloudflare R2) backup info for all data types."""
    return {
        "local":  get_local_backups(),
        "remote": get_remote_backups(),
        "stale_days": get_value("STALE_DAYS", STALE_DAYS),
        "stale_days_by_source": {
            "revolut": get_value("STALE_DAYS_REVOLUT", STALE_DAYS_REVOLUT),
            "wise":    get_value("STALE_DAYS_WISE", STALE_DAYS_WISE),
            "commbank": get_value("STALE_DAYS_COMMBANK", STALE_DAYS_COMMBANK),
            "fx":      get_value("STALE_DAYS_FX", STALE_DAYS_FX),
        },
    }


# ---------------------------------------------------------------------------
# Gap annotations
# ---------------------------------------------------------------------------

class GapAnnotationRequest(BaseModel):
    """Request body for annotating a known gap in location or health data."""

    start_time: datetime
    end_time: datetime
    description: str


@router.post("/annotate_gap", dependencies=[Depends(require_upload_token)])
def annotate_gap(body: GapAnnotationRequest):
    """Record a known gap in location/health data with a human-readable description."""
    start_ts = int(body.start_time.timestamp())
    end_ts = int(body.end_time.timestamp())

    if end_ts <= start_ts:
        raise HTTPException(status_code=400, detail="end_time must be after start_time")

    annotation_id = gap_annotations_table.insert(GapAnnotationRecord(
        start_ts=start_ts, end_ts=end_ts, reason="manual", description=body.description,
    ))
    logger.info(
        "Gap annotation created: id=%d, %s → %s (%s)",
        annotation_id,
        body.start_time.isoformat(),
        body.end_time.isoformat(),
        body.description,
    )

    tolerance = get_value("GAP_ANNOTATION_TOLERANCE_MINUTES", GAP_ANNOTATION_TOLERANCE_MINUTES)
    return {
        "id": annotation_id,
        "start_ts": start_ts,
        "end_ts": end_ts,
        "start_time": body.start_time.isoformat(),
        "end_time": body.end_time.isoformat(),
        "description": body.description,
        "tolerance_minutes": tolerance,
    }


@router.get("/annotations", dependencies=[Depends(require_upload_token)])
def get_annotations():
    """Return all recorded gap annotations ordered by start time."""
    return {"annotations": gap_annotations_table.list_annotations()}


# ---------------------------------------------------------------------------
# Deployment timezone conversion
# ---------------------------------------------------------------------------


def _tz_offset(iana_tz: str) -> str:
    """Return the current UTC offset for an IANA timezone, e.g. '+10:00'."""
    offset = datetime.now(ZoneInfo(iana_tz)).utcoffset()
    total_mins = int(offset.total_seconds() // 60)
    sign = "+" if total_mins >= 0 else "-"
    h, m = divmod(abs(total_mins), 60)
    return f"{sign}{h:02d}:{m:02d}"

class DeploymentTzRequest(BaseModel):
    timezone: str
    latitude: float | None = None
    longitude: float | None = None


@router.post("/deployment_tz", dependencies=[Depends(require_phone_token)])
async def update_deployment_tz(body: DeploymentTzRequest):
    """Update all Prefect deployment cron schedules to fire at the same wall-clock time
    in the given timezone. No-ops if the timezone hasn't changed since the last update."""
    with get_conn(read_only=True) as conn:
        row = conn.execute("""
            SELECT to_tz FROM transition_timezone
            ORDER BY transitioned_at DESC
            LIMIT 1
        """).fetchone()
        current_tz = row["to_tz"] if row else None

    if current_tz == body.timezone:
        logger.info("Timezone unchanged (%s), skipping update.", body.timezone)
        return {"status": "unchanged", "timezone": body.timezone}

    await update_timezones_flow(timezone=body.timezone)

    with get_conn() as conn:
        place_id = None
        if body.latitude is not None and body.longitude is not None:
            place_id = get_place_id(body.latitude, body.longitude, conn=conn)

        conn.execute("""
            INSERT INTO transition_timezone (transitioned_at, from_tz, to_tz, from_offset, to_offset, place_id)
            VALUES (strftime('%Y-%m-%dT%H:%M:%SZ', 'now'), ?, ?, ?, ?, ?)
        """, (
            current_tz,
            body.timezone,
            _tz_offset(current_tz) if current_tz else None,
            _tz_offset(body.timezone),
            place_id,
        ))

    send_notification(
        title="Timezone Changed",
        body=f"Schedules updated: {current_tz or 'unknown'} → {body.timezone}",
        time_sensitive=False,
    )
    logger.info("Timezone changed: %s → %s", current_tz, body.timezone)
    return {"status": "updated", "from": current_tz, "to": body.timezone}

@router.get("/widget_status")
def widget_status():
    return {
        "value": 0.72,
        "label": "72%",
        "symbol": "externaldrive.fill",
        "color": "green"
    }

class PcStateRequest(BaseModel):
    state: str  # 'checking' | 'remote' | 'clear' | 'off'

@router.post("/display/pc", dependencies=[Depends(require_compute_or_upload_token)])
def push_pc_state(body: PcStateRequest):
    """Push PC boot state to the home Pico display."""
    if body.state not in ('checking', 'remote', 'clear', 'off'):
        raise HTTPException(status_code=400, detail="state must be 'checking', 'remote', 'clear', or 'off'")
    sent = _push_to_pico({"type": "pc", "state": body.state})
    if not sent:
        raise HTTPException(status_code=503, detail="Could not reach Pico display")
    return {"status": "sent", "state": body.state}


# ---------------------------------------------------------------------------
# Health gap events - manual export check-off
# ---------------------------------------------------------------------------

class HealthGapDismissRequest(BaseModel):
    note: str | None = None


def _gap_event_json(ev: "health_gap_events.Event") -> dict:
    now = datetime.now(ZoneInfo("UTC"))
    start, end = ev.export_range(now, 2.0)
    return {
        "id": ev.id, "status": ev.status, "critical": ev.critical,
        "metrics": sorted(ev.metrics),
        "window_start": ev.window_start.isoformat(),
        "window_end": ev.window_end.isoformat() if ev.window_end else None,
        "exported_at": ev.exported_at,
        "pulled_at": ev.pulled_at, "pull_attempts": ev.pull_attempts,
        "export_range": [start.isoformat(), end.isoformat()],
    }


@router.get("/health-gaps", dependencies=[Depends(require_upload_token)])
def list_health_gaps(status: str | None = Query(None, pattern="^(open|confirmed|resolved|unrecoverable)$")):
    """List health gap events, optionally filtered by status."""
    with get_conn(read_only=True) as conn:
        events = health_gap_events.list_events(conn, (status,) if status else None)
    return [_gap_event_json(e) for e in events]


def _gap_action(fn, event_id: int, *args):
    conn = get_conn()
    try:
        return _gap_event_json(fn(conn, event_id, datetime.now(ZoneInfo("UTC")), *args))
    except LookupError:
        raise HTTPException(status_code=404, detail="No such health gap event")
    except health_gap_events.EventStateError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    finally:
        conn.close()


@router.post("/health-gaps/{event_id}/exported", dependencies=[Depends(require_upload_token)])
def mark_health_gap_exported(event_id: int):
    """Check off a manual HAE export. The next daily run verifies it: data present
    -> resolved, still empty -> unrecoverable (genuinely not there)."""
    return _gap_action(health_gap_events.mark_exported, event_id)


@router.post("/health-gaps/{event_id}/dismiss", dependencies=[Depends(require_upload_token)])
def dismiss_health_gap(event_id: int, body: HealthGapDismissRequest = Body(default=HealthGapDismissRequest())):
    """Mark a gap genuinely unrecoverable without exporting."""
    return _gap_action(health_gap_events.dismiss, event_id, body.note)
