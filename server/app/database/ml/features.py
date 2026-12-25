"""
database/ml/features.py
~~~~~~~~~~~~~~~~~~~~~~~
Tables of the location models' feature layer (ml/features/): ml_stay_points, ml_hour_facts, ml_day_facts. All are
rebuilt from GPS, visits and places, so nothing here is irreplaceable. Place and visit ids carry no foreign key: a
merge or a delete must not be blocked by a derived row.
"""
from dataclasses import dataclass

from database.base import BaseTable
from database.connection import get_conn


@dataclass
class MlFeatureRecord:
    """Rows are written by ml/features/build.py, not through insert()."""
    pass


class MlFeatureTables(BaseTable[MlFeatureRecord]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS ml_stay_points (
                    id              INTEGER PRIMARY KEY,
                    start_ts        TEXT NOT NULL UNIQUE,
                    end_ts          TEXT NOT NULL,
                    local_date      TEXT NOT NULL,
                    tz              TEXT NOT NULL,
                    lat             REAL NOT NULL,
                    lon             REAL NOT NULL,
                    spread_m        REAL,
                    n_points        INTEGER,
                    duration_mins   REAL,
                    visit_id        INTEGER,
                    known_place_id  INTEGER,
                    feature_version INTEGER NOT NULL
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS ml_hour_facts (
                    hour_utc        TEXT PRIMARY KEY,
                    local_date      TEXT NOT NULL,
                    local_hour      INTEGER NOT NULL,
                    tz              TEXT NOT NULL,
                    state           TEXT NOT NULL CHECK (state IN ('base', 'known', 'other', 'unknown')),
                    known_place_id  INTEGER,
                    distance_m      REAL,
                    coverage        REAL NOT NULL,
                    feature_version INTEGER NOT NULL
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS ml_day_facts (
                    date              TEXT PRIMARY KEY,
                    base_place_id     INTEGER,
                    base_lat          REAL,
                    base_lon          REAL,
                    base_carried      INTEGER,
                    nights_at_base    INTEGER,
                    hours_base        INTEGER,
                    hours_known       INTEGER,
                    hours_other       INTEGER,
                    places_visited    INTEGER,
                    first_time_places INTEGER,
                    max_km_from_base  REAL,
                    distance_km       REAL,
                    left_base_at      TEXT,
                    returned_at       TEXT,
                    minutes_walking   REAL,
                    minutes_driving   REAL,
                    country_code      TEXT,
                    period_id         INTEGER,
                    was_in_transit    INTEGER,
                    phase             TEXT,
                    coverage_pct      REAL,
                    feature_version   INTEGER NOT NULL
                )
            """)
            conn.execute("CREATE INDEX IF NOT EXISTS idx_ml_stay_points_date ON ml_stay_points(local_date)")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_ml_hour_facts_date ON ml_hour_facts(local_date)")

    def insert(self, record: MlFeatureRecord) -> None:
        pass


table = MlFeatureTables()
