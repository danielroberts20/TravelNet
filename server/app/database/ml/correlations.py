"""
database/ml/correlations.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~
Tables written by the feature-correlations flow (scheduled_tasks/compute_feature_correlations.py):

    ml_runs                  one row per run of an ML job (reusable by later models)
    ml_daily_features        the cleaned feature values, day-to-day baselines and country of the latest run
    ml_feature_correlations  one row per (run, view, lag, feature pair)
    ml_baselines             per-country and per-period-kind baselines, rebuilt with every run (ml/baselines.py)

Derived data: the flow rebuilds it every night and manages its own retention, so database/pruning.py excludes it.
Trevor may read all three (decision of 2026-12-04, pinned in Trevor's table-policy tests).
"""

from dataclasses import dataclass

from database.base import BaseTable
from database.connection import get_conn


BASELINES_SQL = """
    CREATE TABLE IF NOT EXISTS ml_baselines (
        scope       TEXT NOT NULL CHECK (scope IN ('kind', 'country', 'phase')),
        scope_key   TEXT NOT NULL,
        feature     TEXT NOT NULL,
        window_days INTEGER NOT NULL,
        median      REAL,
        spread      REAL,
        n           INTEGER NOT NULL,
        first_date  TEXT,
        last_date   TEXT,
        computed_at TEXT NOT NULL,
        PRIMARY KEY (scope, scope_key, feature)
    )
"""


def _init_baselines(conn) -> None:
    """Create ml_baselines, or recreate an older one so its scope check allows "phase". The rows are kept."""
    old = conn.execute("SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'ml_baselines'").fetchone()
    if old and "'phase'" not in old[0]:
        conn.execute("ALTER TABLE ml_baselines RENAME TO ml_baselines_old")
        conn.execute(BASELINES_SQL)
        conn.execute("INSERT INTO ml_baselines SELECT * FROM ml_baselines_old")
        conn.execute("DROP TABLE ml_baselines_old")
    conn.execute(BASELINES_SQL)


@dataclass
class MlCorrelationRecord:
    """Rows are written in bulk by ml/correlations/store.py, not through insert()."""
    pass


# Added in schema version 7.
ML_RUNS_ADDED = (("feature_version", "INTEGER"), ("train_start", "TEXT"), ("train_end", "TEXT"), ("data_hash", "TEXT"),
                 ("scores_json", "TEXT"), ("artefact_path", "TEXT"), ("artefact_sha256", "TEXT"),
                 ("serving", "INTEGER DEFAULT 0"), ("mlflow_run_id", "TEXT"))


class MlCorrelationTables(BaseTable[MlCorrelationRecord]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS ml_runs (
                    id            INTEGER PRIMARY KEY,
                    model         TEXT NOT NULL,
                    version       TEXT NOT NULL,
                    status        TEXT NOT NULL CHECK (status IN ('running', 'success', 'failed')),
                    compute_host  TEXT,
                    started_at    TEXT NOT NULL,
                    finished_at   TEXT,
                    days_used     INTEGER,
                    features_used INTEGER,
                    params_json   TEXT,
                    notes         TEXT,
                    created_at    TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
                )
            """)
            conn.execute("CREATE INDEX IF NOT EXISTS idx_ml_runs_model_status ON ml_runs(model, status, started_at)")
            conn.execute("""
                CREATE TABLE IF NOT EXISTS ml_daily_features (
                    run_id   INTEGER NOT NULL REFERENCES ml_runs(id) ON DELETE CASCADE,
                    date     TEXT NOT NULL,
                    feature  TEXT NOT NULL,
                    value    REAL,
                    baseline REAL,
                    country_code TEXT,
                    period_id INTEGER,
                    PRIMARY KEY (run_id, date, feature)
                )
            """)
            cols = {r[1] for r in conn.execute("PRAGMA table_info(ml_daily_features)")}
            if "period_id" not in cols:         # tables made before schema version 3
                conn.execute("ALTER TABLE ml_daily_features ADD COLUMN period_id INTEGER")
            have = {r[1] for r in conn.execute("PRAGMA table_info(ml_runs)")}
            for name, kind in ML_RUNS_ADDED:    # used by the location models (ml/core/store.py)
                if name not in have:
                    conn.execute(f"ALTER TABLE ml_runs ADD COLUMN {name} {kind}")
            _init_baselines(conn)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS ml_feature_correlations (
                    run_id        INTEGER NOT NULL REFERENCES ml_runs(id) ON DELETE CASCADE,
                    view          TEXT NOT NULL,
                    lag           INTEGER NOT NULL,
                    feature_x     TEXT NOT NULL,
                    feature_y     TEXT NOT NULL,
                    n             INTEGER NOT NULL,
                    n_eff         REAL,
                    spearman_rho  REAL,
                    pearson_r     REAL,
                    ci_low        REAL,
                    ci_high       REAL,
                    p_value       REAL,
                    q_value       REAL,
                    split_half_ok INTEGER,
                    structural    INTEGER NOT NULL DEFAULT 0,
                    robust        INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (run_id, view, lag, feature_x, feature_y)
                )
            """)

    def insert(self, record: MlCorrelationRecord) -> None:
        pass


table = MlCorrelationTables()
