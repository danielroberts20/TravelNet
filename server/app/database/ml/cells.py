"""
database/ml/cells.py
~~~~~~~~~~~~~~~~~~~~
ml_cell_days: the grid squares (about 100 m, ml/location/novelty/model.py) seen on each local day. Written by movement
novelty only.

Derived from GPS, but never pruned: once old GPS is pruned it is the only record that a place had been visited before.
"""
from dataclasses import dataclass

from database.base import BaseTable
from database.connection import get_conn


@dataclass
class MlCellRecord:
    """Rows are written by ml/location/novelty/data.py, not through insert()."""
    pass


class MlCellTables(BaseTable[MlCellRecord]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS ml_cell_days (
                    lat_i    INTEGER NOT NULL,
                    lon_i    INTEGER NOT NULL,
                    date     TEXT NOT NULL,
                    n_points INTEGER NOT NULL,
                    PRIMARY KEY (lat_i, lon_i, date)
                )
            """)
            # The primary key already serves lookups by square; a rebuild deletes by day.
            conn.execute("CREATE INDEX IF NOT EXISTS idx_ml_cell_days_date ON ml_cell_days(date)")

    def insert(self, record: MlCellRecord) -> None:
        pass


table = MlCellTables()
