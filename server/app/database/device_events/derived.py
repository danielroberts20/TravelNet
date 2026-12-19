"""
database/device_events/derived.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Derived state computed from the raw device events. Everything here can be thrown away and recomputed.

  derived_watch_status  one row per watch: the server's "likely dead watch" verdict, since when, and whether we told you
  device_alert_state    one row per (alert kind, device): when a "heartbeat missing" alert started and was last sent
"""
from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from typing import Optional

from database.base import BaseTable
from database.connection import get_conn

WATCH_SCHEMA = """
CREATE TABLE IF NOT EXISTS derived_watch_status (
    device_id           TEXT PRIMARY KEY,           -- the watch
    likely_dead         INTEGER NOT NULL DEFAULT 0,
    reason              TEXT NOT NULL,              -- a short code, see device_events/derive.py
    since               TEXT NOT NULL,              -- when likely_dead last changed
    evaluated_at        TEXT NOT NULL,
    last_sample_at      TEXT,                       -- the watch's newest battery sample (device time, or receipt time if skewed)
    last_level          REAL,
    last_charging_state TEXT,
    phone_last_seen_at  TEXT,                       -- the server last heard the phone (heartbeat or battery sample)
    health_gap          INTEGER,                    -- 1: an open/confirmed watch_vitals gap agrees; NULL: not known
    notified_at         TEXT                        -- the push for the current likely_dead state, if sent
)
"""

ALERT_SCHEMA = """
CREATE TABLE IF NOT EXISTS device_alert_state (
    kind          TEXT NOT NULL,                    -- 'heartbeat_missing'
    device_id     TEXT NOT NULL,
    since         TEXT NOT NULL,
    last_alert_at TEXT NOT NULL,
    PRIMARY KEY (kind, device_id)
)
"""


def init_schema(conn: sqlite3.Connection) -> None:
    conn.execute(WATCH_SCHEMA)
    conn.execute(ALERT_SCHEMA)


@dataclass
class WatchStatusRecord:
    device_id: str
    likely_dead: bool
    reason: str
    since: str
    evaluated_at: str
    last_sample_at: Optional[str] = None
    last_level: Optional[float] = None
    last_charging_state: Optional[str] = None
    phone_last_seen_at: Optional[str] = None
    health_gap: Optional[bool] = None
    notified_at: Optional[str] = None


def _cur(conn: sqlite3.Connection) -> sqlite3.Cursor:
    cur = conn.cursor()
    cur.row_factory = sqlite3.Row
    return cur


def get_watch_status(conn: sqlite3.Connection, device_id: str) -> Optional[sqlite3.Row]:
    return _cur(conn).execute("SELECT * FROM derived_watch_status WHERE device_id = ?", (device_id,)).fetchone()


def upsert_watch_status(conn: sqlite3.Connection, r: WatchStatusRecord) -> None:
    conn.execute(
        """
        INSERT INTO derived_watch_status
            (device_id, likely_dead, reason, since, evaluated_at, last_sample_at, last_level, last_charging_state,
             phone_last_seen_at, health_gap, notified_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(device_id) DO UPDATE SET
            likely_dead = excluded.likely_dead, reason = excluded.reason, since = excluded.since,
            evaluated_at = excluded.evaluated_at, last_sample_at = excluded.last_sample_at,
            last_level = excluded.last_level, last_charging_state = excluded.last_charging_state,
            phone_last_seen_at = excluded.phone_last_seen_at, health_gap = excluded.health_gap,
            notified_at = excluded.notified_at
        """,
        (r.device_id, int(r.likely_dead), r.reason, r.since, r.evaluated_at, r.last_sample_at, r.last_level,
         r.last_charging_state, r.phone_last_seen_at, None if r.health_gap is None else int(r.health_gap),
         r.notified_at))


def get_alert(conn: sqlite3.Connection, kind: str, device_id: str) -> Optional[sqlite3.Row]:
    return _cur(conn).execute("SELECT * FROM device_alert_state WHERE kind = ? AND device_id = ?",
                              (kind, device_id)).fetchone()


def set_alert(conn: sqlite3.Connection, kind: str, device_id: str, since: str, last_alert_at: str) -> None:
    conn.execute("INSERT OR REPLACE INTO device_alert_state (kind, device_id, since, last_alert_at) VALUES (?, ?, ?, ?)",
                 (kind, device_id, since, last_alert_at))


def clear_alert(conn: sqlite3.Connection, kind: str, device_id: str) -> None:
    conn.execute("DELETE FROM device_alert_state WHERE kind = ? AND device_id = ?", (kind, device_id))


class DerivedDeviceTable(BaseTable[WatchStatusRecord]):

    def init(self) -> None:
        with get_conn() as conn:
            init_schema(conn)

    def insert(self, record: WatchStatusRecord) -> None:
        with get_conn() as conn:
            upsert_watch_status(conn, record)


table = DerivedDeviceTable()
