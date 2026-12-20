"""
database/device_events/table.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Raw device events from the iOS/watch app: battery samples and heartbeats (POST /v1/device-events).

These two tables hold exactly what the device said, plus the server's own `received_at` and a clock-skew flag. Nothing
derived is stored here: the "likely dead watch" flag and the alert state live in database/device_events/derived.py, so
they can be recomputed from these rows with new thresholds.

Writes are idempotent: `id` is the item's UUID (the app's idempotency key) and every insert is INSERT OR IGNORE, so the
app can resend a batch until the server confirms it. Timestamps are UTC ISO strings with a Z (the repo's format).
"""
from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from typing import Optional

from database.base import BaseTable
from database.connection import get_conn

BATTERY_SCHEMA = """
CREATE TABLE IF NOT EXISTS device_battery_samples (
    id                   TEXT PRIMARY KEY,                 -- the item's UUID, lower case
    device_id            TEXT NOT NULL,
    user_id              TEXT,                             -- reserved for multi-user; NULL for now
    device_kind          TEXT NOT NULL CHECK (device_kind IN ('phone','watch')),
    level                REAL NOT NULL CHECK (level >= 0 AND level <= 1),
    charging_state       TEXT NOT NULL CHECK (charging_state IN ('unplugged','charging','full','unknown')),
    is_low_power_mode    INTEGER CHECK (is_low_power_mode IN (0,1)),
    recorded_at          TEXT NOT NULL,                    -- the device's clock, UTC
    created_at           TEXT NOT NULL,                    -- when the app queued the item, the device's clock
    received_at          TEXT NOT NULL,                    -- the server's clock
    token_id             TEXT,                             -- which device token uploaded it
    clock_skew           INTEGER NOT NULL DEFAULT 0,       -- 1: the device clock looks wrong (see DEVICE_CLOCK_SKEW_SECONDS)
    skew_seconds         REAL                              -- device clock minus server clock, when the batch said its time
)
"""

HEARTBEAT_SCHEMA = """
CREATE TABLE IF NOT EXISTS device_heartbeats (
    id                   TEXT PRIMARY KEY,
    device_id            TEXT NOT NULL,
    user_id              TEXT,
    sent_at              TEXT NOT NULL,                    -- the device's clock, UTC
    last_sync_at         TEXT,
    permission_status    TEXT NOT NULL CHECK (permission_status IN ('granted','denied','notDetermined')),
    is_watch_linked      INTEGER NOT NULL CHECK (is_watch_linked IN (0,1)),
    app_version          TEXT NOT NULL,
    created_at           TEXT NOT NULL,
    received_at          TEXT NOT NULL,
    token_id             TEXT,
    clock_skew           INTEGER NOT NULL DEFAULT 0,
    skew_seconds         REAL
)
"""

# Added after the first deploy (schema version 5), so existing tables get them with ALTER TABLE ADD COLUMN.
# What woke the app when it took the item: see ITEM_SOURCES in device_events/schema.py. NULL for older rows and for
# apps that do not send it.
SOURCE_COLUMN = ("source", "TEXT CHECK (source IS NULL OR source IN ('foreground','background','manual','watch-relay'))")

INDEXES = (
    "CREATE INDEX IF NOT EXISTS idx_dbs_device_recorded ON device_battery_samples(device_id, recorded_at)",
    "CREATE INDEX IF NOT EXISTS idx_dbs_kind_received ON device_battery_samples(device_kind, received_at)",
    "CREATE INDEX IF NOT EXISTS idx_dhb_device_received ON device_heartbeats(device_id, received_at)",
)


@dataclass
class BatteryRecord:
    id: str
    device_id: str
    device_kind: str
    level: float
    charging_state: str
    recorded_at: str
    created_at: str
    received_at: str
    user_id: Optional[str] = None
    is_low_power_mode: Optional[bool] = None
    token_id: Optional[str] = None
    clock_skew: bool = False
    skew_seconds: Optional[float] = None
    source: Optional[str] = None


@dataclass
class HeartbeatRecord:
    id: str
    device_id: str
    sent_at: str
    permission_status: str
    is_watch_linked: bool
    app_version: str
    created_at: str
    received_at: str
    user_id: Optional[str] = None
    last_sync_at: Optional[str] = None
    token_id: Optional[str] = None
    clock_skew: bool = False
    skew_seconds: Optional[float] = None
    source: Optional[str] = None


def init_schema(conn: sqlite3.Connection) -> None:
    conn.execute(BATTERY_SCHEMA)
    conn.execute(HEARTBEAT_SCHEMA)
    for table in ("device_battery_samples", "device_heartbeats"):
        existing = {r[1] for r in conn.execute(f"PRAGMA table_info({table})").fetchall()}
        if SOURCE_COLUMN[0] not in existing:
            try:
                conn.execute(f"ALTER TABLE {table} ADD COLUMN {SOURCE_COLUMN[0]} {SOURCE_COLUMN[1]}")
            except sqlite3.OperationalError as e:        # another process (API and worker both create tables) won the race
                if "duplicate column name" not in str(e):
                    raise
    for ddl in INDEXES:
        conn.execute(ddl)


def insert_battery(conn: sqlite3.Connection, r: BatteryRecord) -> bool:
    """INSERT OR IGNORE one sample on `conn` (no commit). True if the row is new, False if the id was already stored."""
    cur = conn.execute(
        """
        INSERT OR IGNORE INTO device_battery_samples
            (id, device_id, user_id, device_kind, level, charging_state, is_low_power_mode,
             recorded_at, created_at, received_at, token_id, clock_skew, skew_seconds, source)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (r.id, r.device_id, r.user_id, r.device_kind, r.level, r.charging_state,
         None if r.is_low_power_mode is None else int(r.is_low_power_mode),
         r.recorded_at, r.created_at, r.received_at, r.token_id, int(r.clock_skew), r.skew_seconds, r.source),
    )
    return cur.rowcount > 0


def insert_heartbeat(conn: sqlite3.Connection, r: HeartbeatRecord) -> bool:
    """INSERT OR IGNORE one heartbeat on `conn` (no commit). True if new, False if the id was already stored."""
    cur = conn.execute(
        """
        INSERT OR IGNORE INTO device_heartbeats
            (id, device_id, user_id, sent_at, last_sync_at, permission_status, is_watch_linked, app_version,
             created_at, received_at, token_id, clock_skew, skew_seconds, source)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (r.id, r.device_id, r.user_id, r.sent_at, r.last_sync_at, r.permission_status, int(r.is_watch_linked),
         r.app_version, r.created_at, r.received_at, r.token_id, int(r.clock_skew), r.skew_seconds, r.source),
    )
    return cur.rowcount > 0


class DeviceEventsTable(BaseTable[BatteryRecord]):
    """Creates both raw tables. insert() is the single-sample convenience; the route writes whole batches on one
    connection with insert_battery / insert_heartbeat so a batch is one transaction."""

    def init(self) -> None:
        with get_conn() as conn:
            init_schema(conn)

    def insert(self, record: BatteryRecord) -> bool:
        with get_conn() as conn:
            return insert_battery(conn, record)


table = DeviceEventsTable()
