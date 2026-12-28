"""
database/location/clean/table.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
location_track_clean: the cleaned position of each good Overland fix (ml/location/gps_clean/), and
location_clean_days: how the cleaned track compares with the phone's own, day by day.

The Location map and the journal day map draw location_track_clean; nothing else reads it. Derived data only. location_overland is never changed, the nightly noise flow,
the refresh through the day or the backfill rebuilds any window, and deleting them loses nothing.
"""
from dataclasses import dataclass

from database.base import BaseTable
from database.connection import get_conn


@dataclass
class CleanTrackRecord:
    """Rows are written by ml/location/gps_clean/data.py, not through insert()."""
    pass


class CleanTrackTables(BaseTable[CleanTrackRecord]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS location_track_clean (
                    overland_id INTEGER PRIMARY KEY REFERENCES location_overland(id) ON DELETE CASCADE,
                    latitude    REAL NOT NULL,      -- a still stretch is collapsed to its median point
                    longitude   REAL NOT NULL,
                    moving      INTEGER NOT NULL,   -- 1 = moving, 0 = still
                    spike       INTEGER NOT NULL,   -- 1 = out-and-back the reported speed cannot explain; leave it out
                    misplaced   REAL                -- the classifier's chance that the fix is misplaced (logged only)
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS location_clean_days (
                    date             TEXT PRIMARY KEY,   -- UTC day
                    fixes            INTEGER NOT NULL,
                    spikes           INTEGER NOT NULL,
                    classifier_hits  INTEGER,            -- fixes the classifier would remove
                    still_hours      INTEGER,            -- hours slept through; NULL until the day has step data
                    still_raw_m      REAL,               -- movement recorded in them: all of it false
                    still_clean_m    REAL,
                    foot_raw_m       REAL,               -- distance on foot
                    foot_clean_m     REAL,
                    pedometer_m      REAL,
                    trips            INTEGER,            -- real short trips out of a place and back
                    trips_kept       INTEGER,
                    trips_classifier INTEGER,            -- kept if the classifier were allowed to remove fixes
                    params_id        TEXT NOT NULL,
                    computed_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
                )
            """)

    def insert(self, record: CleanTrackRecord) -> None:
        pass


table = CleanTrackTables()
