"""
database/ml/day_embeddings.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Each day's code, map position, group and most similar day (ml_day_embeddings), and the groups (ml_day_groups). Both are
written by ml/location/embeddings/data.py. A group's row is kept once made, so its number survives a retrain.
"""
from dataclasses import dataclass

from database.base import BaseTable
from database.connection import get_conn


@dataclass
class MlDayEmbeddingRecord:
    pass


class MlDayEmbeddingsTable(BaseTable[MlDayEmbeddingRecord]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS ml_day_embeddings (
                    date                 TEXT PRIMARY KEY,
                    embedding_json       TEXT NOT NULL,
                    umap_x               REAL,
                    umap_y               REAL,
                    reconstruction_error REAL,
                    cluster_label        TEXT,
                    model_version        TEXT NOT NULL,
                    created_at           TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
                    similar_json         TEXT,
                    confidence           REAL
                )
            """)
            have = {r[1] for r in conn.execute("PRAGMA table_info(ml_day_embeddings)")}
            for column, kind in (("similar_json", "TEXT"), ("confidence", "REAL")):
                if column not in have:
                    conn.execute(f"ALTER TABLE ml_day_embeddings ADD COLUMN {column} {kind}")
            conn.execute("""
                CREATE TABLE IF NOT EXISTS ml_day_groups (
                    group_id        INTEGER PRIMARY KEY,
                    n_days          INTEGER NOT NULL,
                    missing_share   REAL NOT NULL,
                    stands_out_json TEXT NOT NULL,
                    active          INTEGER NOT NULL,
                    run_id          INTEGER,
                    updated_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
                    name            TEXT
                )
            """)
            if "name" not in {r[1] for r in conn.execute("PRAGMA table_info(ml_day_groups)")}:
                conn.execute("ALTER TABLE ml_day_groups ADD COLUMN name TEXT")

    def insert(self, record: MlDayEmbeddingRecord) -> None:
        pass


table = MlDayEmbeddingsTable()
