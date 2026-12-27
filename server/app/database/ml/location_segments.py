"""
database/ml/location_segments.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Journeys: built by ml/features/journeys.py with a mode guessed from speed (source 'rule') or given by the owner
(source 'label'). ``mode`` may be 'unknown'; the transport model writes source 'model' while it is live.
"""
from dataclasses import dataclass

from database.base import BaseTable
from database.connection import get_conn


@dataclass
class MlLocationSegmentRecord:
    pass


class MlLocationSegmentsTable(BaseTable[MlLocationSegmentRecord]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS ml_location_segments (
                    id             INTEGER PRIMARY KEY AUTOINCREMENT,
                    start_ts       TEXT NOT NULL,
                    end_ts         TEXT NOT NULL,
                    mode           TEXT NOT NULL,
                    distance_m     REAL,
                    duration_mins  REAL,
                    mean_speed_kph REAL,
                    confidence     REAL,
                    source         TEXT NOT NULL DEFAULT 'model',
                    model_version  TEXT,
                    created_at     TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
                )
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_ml_loc_seg_range
                    ON ml_location_segments(start_ts, end_ts)
            """)
            columns = {r[1] for r in conn.execute("PRAGMA table_info(ml_location_segments)")}
            if "features_json" not in columns:
                conn.execute("ALTER TABLE ml_location_segments ADD COLUMN features_json TEXT")

    def insert(self, record: MlLocationSegmentRecord) -> None:
        pass


table = MlLocationSegmentsTable()
