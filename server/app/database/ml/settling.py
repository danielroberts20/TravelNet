"""
database/ml/settling.py
~~~~~~~~~~~~~~~~~~~~~~~
ml_settling_curves: each measure after each move. Rewritten by ml/location/settling/data.py. `points_json` is the value
on each day since the move (null where there is none), so the Dashboard only reads. jump and the tau columns are null
until a number of days may be shown.
"""
from dataclasses import dataclass

from database.base import BaseTable
from database.connection import get_conn

TABLE = "ml_settling_curves"
COLUMNS = ("move_date", "measure", "usual", "jump", "tau_days", "tau_low", "tau_high", "n_days", "counts",
           "shift_hours", "points_json", "run_id")


@dataclass
class MlSettlingCurveRecord:
    """Rows are written by the model's store(), not through insert()."""
    pass


class MlSettlingCurvesTable(BaseTable[MlSettlingCurveRecord]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute(f"""
                CREATE TABLE IF NOT EXISTS {TABLE} (
                    move_date   TEXT NOT NULL,
                    measure     TEXT NOT NULL,
                    usual       REAL,
                    jump        REAL,
                    tau_days    REAL,
                    tau_low     REAL,
                    tau_high    REAL,
                    n_days      INTEGER NOT NULL,
                    counts      INTEGER NOT NULL,
                    shift_hours REAL NOT NULL,
                    points_json TEXT NOT NULL,
                    run_id      INTEGER,
                    PRIMARY KEY (move_date, measure)
                )
            """)

    def insert(self, record: MlSettlingCurveRecord) -> None:
        pass


table = MlSettlingCurvesTable()
