"""
device_events/derive.py
~~~~~~~~~~~~~~~~~~~~~~~
What the server concludes from the raw device events. Pure rules on a connection; no pushes here (the job sends them).

The "likely dead watch" flag (the server owns it, so thresholds change without an app release; the app keeps its own
quick local rule). A watch is flagged only when ALL of these hold, checked in this order; the first that fails is the
stored `reason`:

  unlinked            the phone's newest heartbeat says no watch is linked        -> not dead (deliberately unpaired)
  phone_silent        the server has not heard the phone lately                   -> cannot tell; a phone problem
                      (DEAD_WATCH_PHONE_ACTIVE_MINUTES)                              is the heartbeat alert's job
  reporting           the watch's newest battery sample is recent                 -> not dead
                      (DEAD_WATCH_STALE_HOURS)
  level_ok            ... its last known level is below DEAD_WATCH_LOW_LEVEL      -> stale but not low: probably the
                                                                                     relay, not the battery
  was_charging        ... and it was not charging or full at that time
  health_data_continues  no heart-rate data arrived after that sample             -> if heart rate keeps arriving, the
                      (DEAD_WATCH_HEALTH_GRACE_MINUTES)                              watch is alive: not dead
  likely_dead         flagged. `health_gap` records whether an open or confirmed watch_vitals gap (health_gap_events)
                      agrees, as corroboration for the alert text.

A sample whose device clock was flagged as skewed counts from when the server received it.
"""
from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Optional

import config.general as cfg
from database.device_events import derived, tokens

HEARTBEAT_MISSING = "heartbeat_missing"
ISO = "%Y-%m-%dT%H:%M:%SZ"


def fmt(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime(ISO)


def parse(s: Optional[str]) -> Optional[datetime]:
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _cur(conn: sqlite3.Connection) -> sqlite3.Cursor:
    cur = conn.cursor()
    cur.row_factory = sqlite3.Row
    return cur


def humanise(delta: timedelta) -> str:
    s = int(delta.total_seconds())
    if s < 3600:
        return f"{max(s // 60, 1)} min"
    if s < 48 * 3600:
        return f"{s / 3600:.0f} h"
    return f"{s / 86400:.0f} days"


@dataclass
class WatchVerdict:
    device_id: str
    likely_dead: bool
    reason: str
    last_sample_at: Optional[str]
    last_level: Optional[float]
    last_charging_state: Optional[str]
    phone_last_seen_at: Optional[str]
    health_gap: Optional[bool]


# --- the watch rule ------------------------------------------------------------------------------------------------

_SEEN_AT = "CASE WHEN clock_skew = 1 THEN received_at ELSE recorded_at END"


def phone_last_seen(conn: sqlite3.Connection) -> Optional[str]:
    """When the server last received anything from a phone (a heartbeat, or a phone battery sample)."""
    row = _cur(conn).execute(
        """SELECT MAX(t) AS t FROM (
               SELECT MAX(received_at) AS t FROM device_heartbeats
               UNION ALL
               SELECT MAX(received_at) FROM device_battery_samples WHERE device_kind = 'phone')""").fetchone()
    return row["t"] if row else None


def _watch_linked(conn: sqlite3.Connection) -> Optional[bool]:
    row = _cur(conn).execute("SELECT is_watch_linked FROM device_heartbeats ORDER BY received_at DESC, rowid DESC LIMIT 1").fetchone()
    return None if row is None else bool(row["is_watch_linked"])


def _heart_rate_after(conn: sqlite3.Connection, after: datetime) -> Optional[bool]:
    """True if heart-rate data exists after `after`; None when the health table is not there to ask."""
    try:
        row = conn.execute("SELECT 1 FROM health_heart_rate WHERE timestamp > ? LIMIT 1", (fmt(after),)).fetchone()
    except sqlite3.OperationalError:
        return None
    return row is not None


def _watch_gap_open(conn: sqlite3.Connection, since: datetime) -> Optional[bool]:
    try:
        row = conn.execute(
            """SELECT 1 FROM health_gap_events
               WHERE group_key = 'watch_vitals' AND status IN ('open','confirmed')
                 AND (window_end IS NULL OR window_end >= ?) LIMIT 1""", (fmt(since),)).fetchone()
    except sqlite3.OperationalError:
        return None
    return row is not None


def evaluate_watches(conn: sqlite3.Connection, now: datetime) -> list[WatchVerdict]:
    """One verdict per watch that has ever sent a battery sample."""
    stale = timedelta(hours=float(cfg.DEAD_WATCH_STALE_HOURS))
    low = float(cfg.DEAD_WATCH_LOW_LEVEL)
    phone_window = timedelta(minutes=float(cfg.DEAD_WATCH_PHONE_ACTIVE_MINUTES))
    grace = timedelta(minutes=float(cfg.DEAD_WATCH_HEALTH_GRACE_MINUTES))

    phone_seen = phone_last_seen(conn)
    phone_dt = parse(phone_seen)
    linked = _watch_linked(conn)
    verdicts = []
    watches = [r["device_id"] for r in _cur(conn).execute(
        "SELECT DISTINCT device_id FROM device_battery_samples WHERE device_kind = 'watch' ORDER BY device_id")]
    for device_id in watches:
        last = _cur(conn).execute(
            f"""SELECT level, charging_state, {_SEEN_AT} AS seen_at FROM device_battery_samples
                WHERE device_id = ? AND device_kind = 'watch' ORDER BY seen_at DESC, received_at DESC LIMIT 1""",
            (device_id,)).fetchone()
        seen_dt = parse(last["seen_at"])

        def verdict(dead: bool, reason: str, gap: Optional[bool] = None) -> WatchVerdict:
            return WatchVerdict(device_id, dead, reason, last["seen_at"], last["level"], last["charging_state"],
                                phone_seen, gap)

        if linked is False:
            verdicts.append(verdict(False, "unlinked"))
        elif phone_dt is None or now - phone_dt > phone_window:
            verdicts.append(verdict(False, "phone_silent"))
        elif now - seen_dt <= stale:
            verdicts.append(verdict(False, "reporting"))
        elif last["level"] >= low:
            verdicts.append(verdict(False, "level_ok"))
        elif last["charging_state"] in ("charging", "full"):
            verdicts.append(verdict(False, "was_charging"))
        elif _heart_rate_after(conn, seen_dt + grace):
            verdicts.append(verdict(False, "health_data_continues"))
        else:
            verdicts.append(verdict(True, "likely_dead", _watch_gap_open(conn, seen_dt)))
    return verdicts


def record_watch_verdicts(conn: sqlite3.Connection, verdicts: list[WatchVerdict], now: datetime) -> list[tuple[WatchVerdict, str]]:
    """Store the verdicts. Returns the changes worth a push: [(verdict, 'dead' | 'recovered')].

    `since` only moves when the flag flips; a push is owed once per flip to dead, and a recovery note only if the dead
    state was ever announced.
    """
    changes = []
    now_s = fmt(now)
    for v in verdicts:
        prev = derived.get_watch_status(conn, v.device_id)
        flipped = prev is None or bool(prev["likely_dead"]) != v.likely_dead
        since = now_s if flipped else prev["since"]
        notified = None if flipped else prev["notified_at"]
        if v.likely_dead and notified is None:
            changes.append((v, "dead"))
            notified = now_s
        elif flipped and prev is not None and prev["likely_dead"] and prev["notified_at"]:
            changes.append((v, "recovered"))
        derived.upsert_watch_status(conn, derived.WatchStatusRecord(
            device_id=v.device_id, likely_dead=v.likely_dead, reason=v.reason, since=since, evaluated_at=now_s,
            last_sample_at=v.last_sample_at, last_level=v.last_level, last_charging_state=v.last_charging_state,
            phone_last_seen_at=v.phone_last_seen_at, health_gap=v.health_gap, notified_at=notified))
    return changes


def watch_message(v: WatchVerdict, now: datetime) -> str:
    seen = parse(v.last_sample_at)
    ago = humanise(now - seen) if seen else "a while"
    level = f"{round(v.last_level * 100)}%" if v.last_level is not None else "unknown"
    extra = " Health data shows a matching gap." if v.health_gap else ""
    return (f"Apple Watch looks dead: last battery reading was {level} {ago} ago and the phone is still reporting.{extra} "
            f"Charge it, or check the watch relay if it is on.")


# --- the phone heartbeat rule --------------------------------------------------------------------------------------

def decide_alert(missing: bool, state: Optional[sqlite3.Row], now: datetime, reminder_hours: float) -> Optional[str]:
    """'down' (first alert), 'reminder' (still down after the reminder interval), 'recovered', or None."""
    if not missing:
        return "recovered" if state is not None else None
    if state is None:
        return "down"
    last = parse(state["last_alert_at"])
    if last is None or now - last >= timedelta(hours=reminder_hours):
        return "reminder"
    return None


def check_phone_heartbeats(conn: sqlite3.Connection, now: datetime) -> list[tuple[str, str, str]]:
    """Look at every device that has sent a heartbeat and return the alerts to push: [(device_id, action, text)].

    A device whose newest heartbeat came in on a revoked token is retired and ignored (its alert state is cleared
    without a recovery note). Alert state is updated here, so each alert is returned once.
    """
    missing_after = timedelta(hours=float(cfg.DEVICE_HEARTBEAT_MISSING_HOURS))
    reminder = float(cfg.DEVICE_ALERT_REMINDER_HOURS)
    out = []
    latest = _cur(conn).execute(
        """SELECT device_id, MAX(received_at) AS last_at, MAX(last_sync_at) AS last_sync FROM device_heartbeats GROUP BY device_id"""
    ).fetchall()
    for row in latest:
        device_id = row["device_id"]
        token_row = _cur(conn).execute(
            "SELECT token_id FROM device_heartbeats WHERE device_id = ? ORDER BY received_at DESC, rowid DESC LIMIT 1",
            (device_id,)).fetchone()
        state = derived.get_alert(conn, HEARTBEAT_MISSING, device_id)
        if not tokens.is_active(conn, token_row["token_id"]):
            if state is not None:
                derived.clear_alert(conn, HEARTBEAT_MISSING, device_id)
            continue
        last_at = parse(row["last_at"])
        age = now - last_at
        action = decide_alert(age > missing_after, state, now, reminder)
        short = device_id[:8]
        if action in ("down", "reminder"):
            since = state["since"] if state else fmt(now)
            derived.set_alert(conn, HEARTBEAT_MISSING, device_id, since, fmt(now))
            out.append((device_id, action, f"No heartbeat from the phone ({short}) for {humanise(age)}. "
                                           f"iOS may have stopped the app: open it once to restart background uploads."))
        elif action == "recovered":
            derived.clear_alert(conn, HEARTBEAT_MISSING, device_id)
            out.append((device_id, action, f"Phone heartbeat is back ({short})."))
    return out
