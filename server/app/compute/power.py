"""
compute/power.py
~~~~~~~~~~~~~~~~
The GPU PC's power policy: wake records, leases, shutdown requests, the power guard's heartbeats, and the pushes that
follow from them. Stored in compute_power (database/compute/power.py). Plan: docs plans/PC_POWER_GUARD.md.

The power guard on the PC (pc/windows/power-guard.ps1) makes the actual decision every 10 minutes, so the PC turns
itself off even when the Pi is unreachable. guard_decision() below is the same rule in Python: the reference the
guard must match (both are checked against pc/guard_cases.json).
"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta, timezone
from typing import Optional

HEARTBEAT_FRESH_MINUTES = 20      # a heartbeat newer than this describes the PC's current state
OVERDUE_MINUTES = 20              # the guard runs every 10 min; past deadline + this, it should have acted
SOON_MINUTES = 60                 # "shuts down in N min" window
NOTIFIED_KEEP = 50


# ── time helpers ──────────────────────────────────────────────────────────────

def fmt(dt: Optional[datetime]) -> Optional[str]:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ") if dt else None


def parse(s) -> Optional[datetime]:
    if not s or not isinstance(s, str):
        return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


# ── the rule (mirrored by the power guard) ───────────────────────────────────

def guard_decision(*, now: datetime, boot: datetime, humans: list[str], marker_at: Optional[datetime],
                   lease_until: Optional[datetime], shutdown_requested_at: Optional[datetime],
                   hard_limit_hours: float, grace_minutes: float) -> dict:
    """When the PC should shut down.

    - A person signed in (any desktop session other than the automatic-logon account): never.
    - A shutdown requested after this boot: now.
    - Otherwise the later of: boot + hard limit (a TravelNet wake, i.e. the boot script's marker is from this boot)
      or boot + grace (any other boot), and the lease's end.
    """
    if humans:
        return {"situation": "person_signed_in", "reason": "person_signed_in", "deadline": None, "action": "none"}
    woke = marker_at is not None and marker_at >= boot
    situation = "wake" if woke else "not_a_wake"
    if shutdown_requested_at is not None and shutdown_requested_at >= boot:
        return {"situation": situation, "reason": "shutdown_requested", "deadline": shutdown_requested_at,
                "action": "shutdown"}
    base = boot + (timedelta(hours=hard_limit_hours) if woke else timedelta(minutes=grace_minutes))
    reason = "hard_limit" if woke else "grace"
    deadline = base
    if lease_until is not None and lease_until > base:
        deadline, reason = lease_until, "lease"
    return {"situation": situation, "reason": reason, "deadline": deadline,
            "action": "shutdown" if now >= deadline else "none"}


def guard_acts(mode: str, decision: dict) -> bool:
    """Whether the guard turns the PC off for this decision. Live mode acts on every shutdown decision. Shadow mode only
    reports its automatic decisions (hard limit, grace, lease) but still carries out a shutdown the owner asked for
    (reason "shutdown_requested"), so a request works even when no SSH route reaches the PC. Mirrored by Test-GuardActs
    in pc/windows/guard-rule.ps1; both pass pc/act_cases.json."""
    if decision.get("action") != "shutdown":
        return False
    return mode == "live" or decision.get("reason") == "shutdown_requested"


def present_humans(*, now: datetime, sessions: list[dict], locked_since: dict, away_minutes: float) -> dict:
    """Which signed-in people count as present. A session locked for at least away_minutes counts as away.

    sessions: [{"user": name, "locked": bool}] (the automatic-logon account already removed). locked_since maps a user to
    when their session was first seen locked; it is returned updated (unlocked or gone users dropped, newly locked users
    added at `now`). Mirrored by Select-PresentHumans in pc/windows/guard-rule.ps1; both pass pc/away_cases.json.
    """
    present, away, since = [], [], {}
    for s in sessions:
        user = (s or {}).get("user")
        if not user:            # an empty entry is never a person (PowerShell can produce one from an empty list)
            continue
        if not s.get("locked"):
            present.append(user)
            continue
        first = parse(locked_since.get(user)) or now
        since[user] = fmt(first)
        (away if now - first >= timedelta(minutes=away_minutes) else present).append(user)
    return {"present": sorted(set(present)), "away": sorted(set(away)), "locked_since": since}


# ── storage ───────────────────────────────────────────────────────────────────

def _row(conn: sqlite3.Connection, sql: str, args=()) -> Optional[dict]:
    conn.row_factory = sqlite3.Row
    r = conn.execute(sql, args).fetchone()
    return dict(r) if r else None


def latest(conn: sqlite3.Connection) -> Optional[dict]:
    return _row(conn, "SELECT * FROM compute_power ORDER BY id DESC LIMIT 1")


def last_wake(conn: sqlite3.Connection) -> Optional[str]:
    r = _row(conn, "SELECT woken_at FROM compute_power WHERE woken_at IS NOT NULL ORDER BY id DESC LIMIT 1")
    return r["woken_at"] if r else None


def record_wake(conn: sqlite3.Connection, source: str, now: datetime) -> int:
    """A new wake starts a new row. A lease that has not ended carries over; a shutdown request does not."""
    prev = latest(conn)
    lease = None
    if prev and parse(prev.get("lease_until")) and parse(prev["lease_until"]) > now:
        lease = (prev["lease_until"], prev.get("lease_reason"), prev.get("lease_set_at"))
    cur = conn.execute(
        "INSERT INTO compute_power (woken_at, source, lease_until, lease_reason, lease_set_at) VALUES (?, ?, ?, ?, ?)",
        (fmt(now), source, *(lease or (None, None, None))))
    conn.commit()
    return int(cur.lastrowid)


def _current_id(conn: sqlite3.Connection, now: datetime) -> int:
    row = latest(conn)
    if row:
        return row["id"]
    cur = conn.execute("INSERT INTO compute_power (source) VALUES ('none')")
    conn.commit()
    return int(cur.lastrowid)


def set_lease(conn: sqlite3.Connection, hours: float, reason: str, now: datetime, max_hours: float) -> datetime:
    if not hours or hours <= 0:
        raise ValueError("hours must be positive")
    hours = min(float(hours), float(max_hours))
    until = now + timedelta(hours=hours)
    conn.execute("UPDATE compute_power SET lease_until = ?, lease_reason = ?, lease_set_at = ? WHERE id = ?",
                 (fmt(until), (reason or "")[:200], fmt(now), _current_id(conn, now)))
    conn.commit()
    return until


def end_lease(conn: sqlite3.Connection, now: datetime) -> None:
    row = latest(conn)
    if row:
        conn.execute("UPDATE compute_power SET lease_until = NULL, lease_reason = NULL, lease_set_at = ? WHERE id = ?",
                     (fmt(now), row["id"]))
        conn.commit()


def restore_lease(conn: sqlite3.Connection, lease: dict, now: datetime) -> None:
    """Put back a lease (a row read earlier) that a job replaced with its own."""
    conn.execute("UPDATE compute_power SET lease_until = ?, lease_reason = ?, lease_set_at = ? WHERE id = ?",
                 (lease["lease_until"], lease["lease_reason"], lease["lease_set_at"], _current_id(conn, now)))
    conn.commit()


def request_shutdown(conn: sqlite3.Connection, now: datetime, source: Optional[str] = None) -> None:
    """Record that someone asked for a shutdown, and who (the source names the push that follows)."""
    conn.execute("UPDATE compute_power SET shutdown_requested_at = ?, shutdown_source = ? WHERE id = ?",
                 (fmt(now), source, _current_id(conn, now)))
    conn.commit()


def lease_view(conn: sqlite3.Connection, now: datetime, limits: dict) -> dict:
    """What the power guard reads (GET /compute/lease)."""
    row = latest(conn) or {}
    lease_until = parse(row.get("lease_until"))
    return {
        "woken_at": last_wake(conn),
        "lease_until": fmt(lease_until) if lease_until and lease_until > now else None,
        "lease_reason": row.get("lease_reason") if lease_until and lease_until > now else None,
        "shutdown_requested_at": row.get("shutdown_requested_at"),
        "server_time": fmt(now),
        **limits,
    }


def store_heartbeat(conn: sqlite3.Connection, hb: dict, now: datetime) -> dict:
    row_id = _current_id(conn, now)
    conn.execute("UPDATE compute_power SET last_heartbeat_at = ?, last_heartbeat_json = ?, booted_at = ? WHERE id = ?",
                 (fmt(now), json.dumps(hb, sort_keys=True), hb.get("boot_time"), row_id))
    conn.commit()
    return latest(conn)


# ── pushes ────────────────────────────────────────────────────────────────────

def _heartbeat(row: dict) -> dict:
    try:
        return json.loads(row.get("last_heartbeat_json") or "{}")
    except ValueError:
        return {}


def plan_notifications(row: Optional[dict], now: datetime, *, pc_reachable: Optional[bool], silent_minutes: float,
                       include_logins: bool = False, grace_minutes: Optional[float] = None
                       ) -> tuple[list[tuple[str, str]], dict]:
    """The pushes due for the current row, each at most once. Returns ([(title, body)], updated notified dict).

    include_logins: also report the admin SSH logins in the latest heartbeat (done once, when the heartbeat arrives).
    grace_minutes: the grace period after a boot that was not a wake (named in that boot's push).
    """
    if not row:
        return [], {}
    try:
        notified = json.loads(row.get("notified_json") or "{}")
    except ValueError:
        notified = {}
    out: list[tuple[str, str]] = []

    def once(key: str, title: str, body: str) -> None:
        if key not in notified:
            notified[key] = fmt(now)
            out.append((title, body))

    hb = _heartbeat(row)
    hb_at = parse(row.get("last_heartbeat_at"))
    fresh = hb_at is not None and now - hb_at <= timedelta(minutes=HEARTBEAT_FRESH_MINUTES)
    deadline = parse(hb.get("deadline"))
    live = hb.get("mode") == "live"
    reason = hb.get("reason") or "limit"
    acts = guard_acts(hb.get("mode") or "shadow", {"action": "shutdown", "reason": reason})  # would it act at its deadline

    if fresh and deadline:
        left = deadline - now
        if live and timedelta(0) < left <= timedelta(minutes=SOON_MINUTES):
            mins = max(1, int(left.total_seconds() // 60))
            once(f"soon:{fmt(deadline)}", "💻 PC shuts down soon",
                 f"The power guard turns the PC off in about {mins} min ({reason}). "
                 "To keep it on, POST /compute/lease with the hours needed.")
        # Not overdue if the guard's latest report says it shut the PC down (in a mode where it acts; in shadow mode
        # "shutdown" only means "would"), or TravelNet cannot reach the PC: the report stays "fresh" for
        # HEARTBEAT_FRESH_MINUTES after the shutdown, longer than OVERDUE_MINUTES past a deadline the guard met on its
        # next 10-minute run (a false "still on" push on 2026-12-06).
        shut_down = (hb.get("action") == "shutdown" and acts) or pc_reachable is False
        if (now - deadline > timedelta(minutes=OVERDUE_MINUTES) and hb.get("situation") != "person_signed_in"
                and not shut_down):
            if acts:
                once(f"overdue:{fmt(deadline)}", "💻 PC still on past its deadline",
                     f"The power guard should have shut the PC down at {fmt(deadline)} ({reason}). Check the guard.")
            else:
                once(f"shadow:{fmt(deadline)}", "💻 Power guard (shadow): would shut down",
                     f"In live mode the PC would have been turned off at {fmt(deadline)} ({reason}).")
    boot = parse(hb.get("boot_time"))
    if fresh and hb.get("situation") == "not_a_wake" and boot is not None and timedelta(0) <= now - boot <= timedelta(minutes=30):
        # Nobody asked TravelNet for this boot: say so, once per boot (the "online" push covers a wake).
        grace = f" The power guard turns it off about {int(grace_minutes)} min after boot unless someone signs in." if grace_minutes else ""
        once(f"boot:{hb.get('boot_time')}", "💻 PC started outside TravelNet",
             "It booted without a TravelNet wake request (power button, power restored, or a restart)." + grace)
    if fresh and acts and hb.get("action") == "shutdown":
        once(f"off:{fmt(deadline) or hb.get('boot_time')}", "💻 PC turned off by the power guard",
             f"Reason: {reason}.")
    if hb_at is not None and not fresh and pc_reachable and now - hb_at > timedelta(minutes=silent_minutes):
        once(f"silent:{fmt(hb_at)}", "💻 Power guard silent",
             f"The PC answers on the network but its power guard last reported at {fmt(hb_at)}.")
    if fresh and hb.get("situation") == "person_signed_in":
        for user in hb.get("humans") or []:
            once(f"signin:{hb.get('boot_time')}:{user}", "👤 Someone is using the PC",
                 f"{user} is signed in at the PC. The power guard will not shut it down while they are.")
    if include_logins:
        # One push per heartbeat for all of its new logins: an admin session is many SSH logins, one per command.
        fresh_logins = []
        for login in hb.get("ssh_logins") or []:
            key = f"login:{login.get('time')}:{login.get('user')}:{login.get('address')}"
            if key not in notified:
                notified[key] = fmt(now)
                fresh_logins.append(login)
        if fresh_logins:
            times = sorted(str(l.get("time")) for l in fresh_logins)
            who = ", ".join(sorted({f"{l.get('user')} from {l.get('address')}" for l in fresh_logins}))
            n = len(fresh_logins)
            span = times[0] if n == 1 else f"{times[0]} to {times[-1]}"
            out.append(("🔐 Admin login to the PC", f"{n} SSH login{'s' if n > 1 else ''}: {who} ({span})."))

    if len(notified) > NOTIFIED_KEEP:
        notified = dict(sorted(notified.items(), key=lambda kv: kv[1])[-NOTIFIED_KEEP:])
    return out, notified


def save_notified(conn: sqlite3.Connection, row_id: int, notified: dict) -> None:
    conn.execute("UPDATE compute_power SET notified_json = ? WHERE id = ?", (json.dumps(notified, sort_keys=True), row_id))
    conn.commit()
