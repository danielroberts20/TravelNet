"""
database/location/track/table.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
location_track_smoothed: the Kalman/RTS-smoothed position of each good Overland fix (see
database/location/noise/kalman.py), plus the location_track view that puts it next to the raw fix.

Derived data only: the raw location_overland row is never changed, the table is rebuilt for any window by the
nightly noise flow (or the backfill), and deleting it loses nothing. One row per surviving fix; flagged fixes
(tier 1, 2 or 3) have none.
"""

from dataclasses import dataclass
from typing import Optional

from database.base import BaseTable
from database.connection import get_conn


@dataclass
class TrackPointRecord:
    overland_id: int
    latitude: float
    longitude: float
    speed_ms: Optional[float]
    snapped: bool


class LocationTrackTable(BaseTable[TrackPointRecord]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute("""
            CREATE TABLE IF NOT EXISTS location_track_smoothed (
                overland_id INTEGER PRIMARY KEY REFERENCES location_overland(id) ON DELETE CASCADE,
                latitude    REAL NOT NULL,      -- smoothed (RTS) position
                longitude   REAL NOT NULL,
                speed_ms    REAL,               -- smoothed speed
                snapped     INTEGER NOT NULL DEFAULT 0,   -- 1 = part of a stationary stretch collapsed to one point
                computed_at TEXT NOT NULL DEFAULT(strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
            );""")

    def init_view(self) -> None:
        """(Re)create location_track: smoothed and raw position side by side. Created after the tables it joins."""
        with get_conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute("DROP VIEW IF EXISTS location_track")
            conn.execute("""
                CREATE VIEW location_track AS
                SELECT o.id AS overland_id, o.timestamp,
                       t.latitude, t.longitude, t.speed_ms, t.snapped,
                       o.latitude AS raw_latitude, o.longitude AS raw_longitude,
                       o.horizontal_accuracy AS accuracy, o.place_id
                FROM location_track_smoothed t
                JOIN location_overland o ON o.id = t.overland_id
            """)
            conn.commit()

    def insert(self, record: TrackPointRecord) -> None:
        with get_conn() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO location_track_smoothed (overland_id, latitude, longitude, speed_ms, snapped)"
                " VALUES (?, ?, ?, ?, ?)",
                (record.overland_id, record.latitude, record.longitude, record.speed_ms, int(record.snapped)),
            )


table = LocationTrackTable()
