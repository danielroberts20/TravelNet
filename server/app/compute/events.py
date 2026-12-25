"""
compute/events.py
~~~~~~~~~~~~~~~~~
The wording of the GPU PC's "online" and "offline" pushes: not just that it changed, but why, and who or what asked.

Pure functions over the newest compute_power row (compute/power.py), so they are tested without a PC, a network or a
clock. Sent by the SSH poll in compute/ssh.py. Times are shown in the trip's current timezone.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone, tzinfo
from typing import Optional
from zoneinfo import ZoneInfo

from compute.power import HEARTBEAT_FRESH_MINUTES, _heartbeat, guard_acts, parse

# Who asked for a wake or a shutdown (WAKE_SOURCES in compute/router.py).
SOURCE_LABELS = {
    "dashboard": "the Dashboard",
    "shortcut": "a Shortcut",
    "trevor": "Trevor",
    "watchdog": "the Watchdog",
    "photos": "the photo description run",
    "training": "location model training",
    "api": "the API (no source given)",
}

# Why the power guard turned the PC off (compute/power.py guard_decision).
REASON_LABELS = {
    "hard_limit": "its hard time limit after a TravelNet wake",
    "grace": "the grace period after a boot that was not a TravelNet wake",
    "lease": "the end of its lease",
    "shutdown_requested": "a shutdown request",
}

RECENT_WAKE_MINUTES = 30        # a wake older than this does not explain the PC coming online now
RECENT_REQUEST_MINUTES = 30     # a shutdown request older than this does not explain the PC going offline now


def source_label(source: Optional[str]) -> str:
    return SOURCE_LABELS.get(source or "", "an unknown source")


def trip_tz(conn) -> tzinfo:
    """The trip's current timezone (newest timezone transition), UTC if none is recorded or the table is missing."""
    try:
        row = conn.execute("SELECT to_tz FROM transition_timezone WHERE to_tz IS NOT NULL "
                           "ORDER BY transitioned_at DESC, id DESC LIMIT 1").fetchone()
        return ZoneInfo(row[0]) if row and row[0] else timezone.utc
    except Exception:
        return timezone.utc


def clock(dt: datetime, tz: tzinfo = timezone.utc) -> str:
    """'14:02 AEDT'."""
    return dt.astimezone(tz).strftime("%H:%M %Z").strip()


def duration(td: timedelta) -> str:
    s = max(0, int(td.total_seconds()))
    if s < 90:
        return f"{s} s"
    if s < 3600:
        return f"{s // 60} min {s % 60:02d} s"
    h, m = divmod(s // 60, 60)
    return f"{h} h {m:02d} min" if h < 48 else f"{h // 24} d {h % 24} h"


def online_message(row: Optional[dict], now: datetime, *, tz: tzinfo = timezone.utc, first_check: bool = False,
                   grace_minutes: Optional[float] = None) -> tuple[str, str]:
    """(title, body) for the PC becoming reachable over SSH."""
    row = row or {}
    woken = parse(row.get("woken_at"))
    if woken and timedelta(0) <= now - woken <= timedelta(minutes=RECENT_WAKE_MINUTES):
        who = source_label(row.get("source"))
        took = now - woken
        if took < timedelta(seconds=15):
            how = f"Wake request from {who} at {clock(woken, tz)}; it was already on."
        else:
            how = f"Woken by {who} at {clock(woken, tz)}; reachable after {duration(took)}."
        lease = parse(row.get("lease_until"))
        if lease and lease > now:
            reason = f": {row['lease_reason']}" if row.get("lease_reason") else ""
            how += f" Kept on until {clock(lease, tz)}{reason}."
        return f"💻 PC online: woken by {who}", how
    body = ("TravelNet sent no wake request in the last "
            f"{RECENT_WAKE_MINUTES} min, so it was started at the PC (power button), came back when power returned, "
            "or restarted.")
    if grace_minutes:
        body += f" The power guard turns it off about {int(grace_minutes)} min after boot unless someone signs in."
    if first_check:
        body += " (First check since the API started.)"
    return "💻 PC online: not a TravelNet wake", body


def offline_message(row: Optional[dict], now: datetime, *, tz: tzinfo = timezone.utc,
                    online_for: Optional[timedelta] = None) -> tuple[str, str]:
    """(title, body) for the PC no longer answering over SSH."""
    row = row or {}
    hb = _heartbeat(row)
    hb_at = parse(row.get("last_heartbeat_at"))
    hb_fresh = hb_at is not None and timedelta(0) <= now - hb_at <= timedelta(minutes=HEARTBEAT_FRESH_MINUTES)
    asked_at = parse(row.get("shutdown_requested_at"))
    asked = asked_at is not None and timedelta(0) <= now - asked_at <= timedelta(minutes=RECENT_REQUEST_MINUTES)
    reason = hb.get("reason") or ""
    guard_acted = (hb_fresh and hb.get("action") == "shutdown"
                   and guard_acts(hb.get("mode") or "shadow", {"action": "shutdown", "reason": reason}))
    tail = f" It had been reachable for {duration(online_for)}." if online_for else ""

    if asked:
        who = source_label(row.get("shutdown_source"))
        return (f"💻 PC offline: shut down by {who}",
                f"Shutdown requested by {who} at {clock(asked_at, tz)}.{tail}")
    if guard_acted:
        why = REASON_LABELS.get(reason, reason or "its rules")
        return "💻 PC offline: power guard", f"The power guard turned it off because of {why}.{tail}"
    seen = f" The power guard last reported {duration(now - hb_at)} ago." if hb_at else ""
    return ("💻 PC offline: unexpected",
            "No shutdown was requested and the power guard did not report turning it off. Likely a power cut, a crash, "
            "a Windows restart or update, someone shutting it down at the PC, or the network between TravelNet and the "
            f"PC dropping.{seen}{tail}")
