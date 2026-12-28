"""
compute/router.py
~~~~~~~~~~~~~~~~~
Routes for the GPU PC: wake, status, shutdown, and the power guard's lease and heartbeat (compute/power.py).

Auth: the PC's narrow COMPUTE_API_TOKEN or the upload token on every route, except the heartbeat, which only the PC
sends (compute token only).
"""

import logging
from datetime import datetime, timezone
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field

from auth import (require_compute_or_upload_token, require_compute_token, require_upload_token,
                  require_wake_token)
from compute import logs, power
from compute.ssh import get_last_wol, reachability, shutdown_now, wake_pc
from database.connection import get_conn
from notifications import send_notification

router = APIRouter()
logger = logging.getLogger(__name__)

WAKE_SOURCES = {"api", "shortcut", "dashboard", "trevor", "watchdog", "photos", "training"}


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _limits() -> dict:
    from config.general import (COMPUTE_AWAY_MINUTES, COMPUTE_GRACE_MINUTES, COMPUTE_HARD_LIMIT_HOURS,
                                COMPUTE_LEASE_MAX_HOURS, COMPUTE_WAKE_WINDOW_SECONDS)
    return {"hard_limit_hours": float(COMPUTE_HARD_LIMIT_HOURS), "grace_minutes": float(COMPUTE_GRACE_MINUTES),
            "lease_max_hours": float(COMPUTE_LEASE_MAX_HOURS),
            "wake_window_seconds": int(COMPUTE_WAKE_WINDOW_SECONDS),
            "away_minutes": float(COMPUTE_AWAY_MINUTES)}


@router.post("/wake", dependencies=[Depends(require_wake_token)])
def wake(source: str = Query("api")):
    """Record the wake (so the PC's boot script recognises it, even after an API restart), then send the packet."""
    src = source if source in WAKE_SOURCES else "api"
    with get_conn() as conn:
        power.record_wake(conn, src, _now())
    wake_pc()
    logger.info("Wake command sent to PC (source=%s)", src)
    return {"status": "wake command sent"}


@router.get("/pc-status", dependencies=[Depends(require_compute_or_upload_token)])
def pc_status():
    """{active, polling, changed_at}: see compute.ssh.reachability()."""
    return reachability()


@router.get("/logs", dependencies=[Depends(require_upload_token)])
def pc_logs(after: int = Query(0, ge=0), limit: int = Query(1000, ge=1, le=2000)):
    """The PC's logs as collected on the Pi (compute/logs.py). Reading them never touches or wakes the PC.
    `last_wake` says when and why TravelNet last woke it."""
    with get_conn() as conn:
        row = power.latest(conn)
    out = logs.store().view(after, limit)
    out["last_wake"] = {"woken_at": row["woken_at"], "source": row["source"]} if row else None
    return out


@router.get("/last-wol", dependencies=[Depends(require_compute_or_upload_token)])
def last_wol():
    """When TravelNet last woke the PC. Read from compute_power; the old /tmp file only as a fallback."""
    with get_conn() as conn:
        ts = power.last_wake(conn)
    return {"timestamp": ts or get_last_wol(), "window_seconds": _limits()["wake_window_seconds"]}


@router.post("/shutdown", dependencies=[Depends(require_wake_token)])
def shutdown(source: str = Query("api")):
    """Record the request (the PC's power guard carries it out within ~10 min, even in shadow mode and with WSL
    down), then try to shut down straight away over SSH and say whether that worked.

    {"status": "sent", "route": "wsl" | "windows"}: a route took the command; the PC is going off now.
    {"status": "requested", "route": null}: no route answered; the guard will turn the PC off at its next check.
    """
    src = source if source in WAKE_SOURCES else "api"
    with get_conn() as conn:
        power.request_shutdown(conn, _now(), src)
    try:
        result = shutdown_now()
    except Exception as exc:  # never lose the recorded request to an unexpected error
        result = {"route": None, "error": f"{type(exc).__name__}: {exc}"}
    if result["route"]:
        logger.info("PC shutdown sent over %s", result["route"])
        return {"status": "sent", "route": result["route"]}
    logger.warning("PC shutdown: no SSH route answered (%s); the power guard will act on the request", result["error"])
    return {"status": "requested", "route": None}


@router.get("/lease", dependencies=[Depends(require_compute_or_upload_token)])
def get_lease():
    with get_conn() as conn:
        return power.lease_view(conn, _now(), _limits())


class LeaseRequest(BaseModel):
    hours: float = Field(gt=0)
    reason: str = Field(default="", max_length=200)


@router.post("/lease", dependencies=[Depends(require_compute_or_upload_token)])
def set_lease(body: LeaseRequest):
    """Keep the PC on until now + hours (capped at COMPUTE_LEASE_MAX_HOURS). Calling it again replaces the lease."""
    limits = _limits()
    with get_conn() as conn:
        until = power.set_lease(conn, body.hours, body.reason, _now(), limits["lease_max_hours"])
    logger.info("PC lease set until %s (%s)", power.fmt(until), body.reason)
    return {"lease_until": power.fmt(until), "capped": body.hours > limits["lease_max_hours"]}


@router.delete("/lease", dependencies=[Depends(require_compute_or_upload_token)])
def delete_lease():
    with get_conn() as conn:
        power.end_lease(conn, _now())
    logger.info("PC lease ended")
    return {"status": "lease ended"}


class SshLogin(BaseModel):
    time: Optional[str] = None
    user: Optional[str] = None
    address: Optional[str] = None


class Heartbeat(BaseModel):
    guard_version: str = ""
    mode: str = Field(pattern="^(shadow|live)$")
    boot_time: Optional[str] = None
    situation: Optional[str] = None
    reason: Optional[str] = None
    deadline: Optional[str] = None
    humans: list[str] = []
    away: list[str] = []          # signed in but locked for at least away_minutes (guard v3)
    wsl_up: Optional[bool] = None
    action: str = "none"
    lease_source: Optional[str] = None
    ssh_logins: list[SshLogin] = []


@router.post("/heartbeat", dependencies=[Depends(require_compute_token)])
def heartbeat(body: Heartbeat):
    """The power guard's report (every 10 min). Pushes whatever it makes due: shutdown soon, shadow decisions,
    the guard turning the PC off, and each admin SSH login."""
    from config.general import COMPUTE_GUARD_SILENT_MINUTES
    now = _now()
    hb = body.model_dump()
    with get_conn() as conn:
        row = power.store_heartbeat(conn, hb, now)
        pushes, notified = power.plan_notifications(row, now, pc_reachable=True,
                                                    silent_minutes=float(COMPUTE_GUARD_SILENT_MINUTES),
                                                    include_logins=True,
                                                    grace_minutes=_limits()["grace_minutes"])
        power.save_notified(conn, row["id"], notified)
    for title, text in pushes:
        send_notification(title=title, body=text)
    if body.action == "shutdown":
        logger.info("Power guard reports a shutdown (%s, mode %s)", body.reason, body.mode)
    return {"status": "ok", "pushed": len(pushes)}
