"""
database/ml/model_store.py
~~~~~~~~~~~~~~~~~~~~~~~~~~
Tables of the location model framework (ml/core/):

    ml_model_status  one row per model: mode, data gate, scores and what is serving. Written by the runner.
    ml_predictions   predictions of the model and of its simple method, with the outcome filled in later. Runner.
    ml_labels        the owner's answers. Written by review kinds only; the one table here that cannot be rebuilt,
                     so neither pruning nor the admin reset may touch it.

None is pruned (database/pruning.py). Runs are in ml_runs (database/ml/correlations.py).
"""
from dataclasses import dataclass

from database.base import BaseTable
from database.connection import get_conn


@dataclass
class MlModelRecord:
    """Rows are written by ml/core/store.py and the review kinds, not through insert()."""
    pass


class MlModelTables(BaseTable[MlModelRecord]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS ml_model_status (
                    model          TEXT PRIMARY KEY,
                    mode           TEXT,
                    can_train      INTEGER,
                    can_show       INTEGER,
                    reason         TEXT,
                    metric         TEXT,
                    model_score    REAL,
                    simple_score   REAL,
                    serving_run_id INTEGER,
                    last_run_at    TEXT,
                    last_error     TEXT
                )
            """)
            # value and actual have no declared type: a model may predict a number or a label.
            # key is '' rather than NULL, so the unique constraint holds.
            conn.execute("""
                CREATE TABLE IF NOT EXISTS ml_predictions (
                    id         INTEGER PRIMARY KEY,
                    model      TEXT NOT NULL,
                    run_id     INTEGER,
                    ts_key     TEXT NOT NULL,
                    key        TEXT NOT NULL DEFAULT '',
                    value,
                    actual,
                    surprise   REAL,
                    source     TEXT NOT NULL CHECK (source IN ('model', 'simple')),
                    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
                    UNIQUE (model, ts_key, key, source)
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS ml_labels (
                    id            INTEGER PRIMARY KEY,
                    kind          TEXT NOT NULL,
                    ref_key       TEXT NOT NULL,
                    entity_id     INTEGER,
                    start_ts      TEXT,
                    end_ts        TEXT,
                    value         TEXT,
                    detail_json   TEXT,
                    source        TEXT NOT NULL CHECK (source IN ('review', 'manual')),
                    created_at    TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
                    superseded_by INTEGER REFERENCES ml_labels(id)
                )
            """)
            conn.execute("CREATE INDEX IF NOT EXISTS idx_ml_labels_ref ON ml_labels(kind, ref_key)")
            # The answers about short nights, on their own: what the Dashboard and Trevor read (database/health/sleep/labels.py).
            conn.execute("""
                CREATE VIEW IF NOT EXISTS sleep_night_labels AS
                SELECT ref_key AS night, value AS issue, created_at FROM ml_labels
                WHERE kind = 'low_sleep' AND superseded_by IS NULL
            """)

    def insert(self, record: MlModelRecord) -> None:
        pass


table = MlModelTables()
