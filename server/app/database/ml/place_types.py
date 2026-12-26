"""
database/ml/place_types.py
~~~~~~~~~~~~~~~~~~~~~~~~~~
What each place is to the owner (ml_place_types), and the weekly grouping of places used to choose what to ask about
(ml_place_groupings). Written by the place types model (ml/location/place_types/data.py) only.

Never pruned: a closed row is the record of what a place was said to be.
"""
from dataclasses import dataclass

from database.base import BaseTable
from database.connection import get_conn


@dataclass
class MlPlaceTypeRecord:
    """Rows are written by ml/location/place_types/data.py, not through insert()."""
    pass


class MlPlaceTypeTables(BaseTable[MlPlaceTypeRecord]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS ml_place_types (
                    id             INTEGER PRIMARY KEY AUTOINCREMENT,
                    known_place_id INTEGER NOT NULL,
                    family         TEXT NOT NULL,
                    confidence     REAL NOT NULL,
                    source         TEXT NOT NULL CHECK (source IN ('rule', 'model', 'label')),
                    run_id         INTEGER,
                    valid_from     TEXT NOT NULL,
                    valid_to       TEXT
                )
            """)
            conn.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_ml_place_types_open "
                         "ON ml_place_types(known_place_id) WHERE valid_to IS NULL")
            conn.execute("""
                CREATE TABLE IF NOT EXISTS ml_place_groupings (
                    week        TEXT PRIMARY KEY,
                    method      TEXT NOT NULL,
                    n_groups    INTEGER NOT NULL,
                    n_places    INTEGER NOT NULL,
                    steadiness  REAL NOT NULL,
                    agreement   REAL,
                    groups_json TEXT NOT NULL,
                    created_at  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
                )
            """)

    def insert(self, record: MlPlaceTypeRecord) -> None:
        pass


table = MlPlaceTypeTables()
