"""
database/schema_version/table.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The schema ledger: one row per recorded schema step.

This is only the ledger. The tables still create themselves with
`CREATE TABLE IF NOT EXISTS`; a numbered migration runner that replaces that
pattern is a later step (see plans/LONG_TERM_DATA_MODEL.md). Recording the
version now means a rebuilt database and production can be compared.

Add a SCHEMA_HISTORY entry whenever a change adds or alters a table. init()
records missing versions once, so a restart never adds duplicate rows.
"""
from dataclasses import dataclass

from database.base import BaseTable
from database.connection import get_conn

# Every step so far. init() records any that are missing, so a rebuilt database lists the same history as production.
SCHEMA_HISTORY = {
    1: "Baseline ledger; adds periods and daily_summary.period_id",
    2: "periods gain journal_cadence and journal_retro_days (per-period journal rules)",
    3: "ml_daily_features gains period_id; new ml_baselines (per-country and per-kind baselines)",
    4: "iOS app device events: device_battery_samples, device_heartbeats, device_tokens, derived_watch_status, device_alert_state",
    5: "device_battery_samples and device_heartbeats gain a nullable source column (what woke the app)",
    6: "journal_entries gains trevor_visible (default 1) and the journal_visible view, Trevor's only door to entries",
    7: "location model framework: ml_model_status, ml_predictions, ml_labels; ml_runs gains run and artefact columns",
    8: "location feature layer: ml_stay_points, ml_hour_facts, ml_day_facts",
    9: "movement novelty: ml_cell_days",
    10: "trip phase rule: ml_segments gains source, confirmed_at, base_place_id, country_code, detail_json; ml_baselines gains the phase scope",
    11: "journeys: ml_location_segments gains features_json",
    12: "place clusters: ml_location_clusters gains known_place_id, n_stays, n_days, radius_m, run_id; ml_location_cluster_members is keyed by stop",
    13: "openai_credit_entries (OpenAI balances entered by hand)",
    14: "GPS cleaning in shadow: location_track_clean, location_clean_days",
    15: "place types: ml_place_types, ml_place_groupings",
    16: "learned trip phases: ml_trip_states, ml_trip_days",
    17: "settling in after moves: ml_settling_curves",
    18: "day types: ml_day_embeddings gains similar_json and confidence; ml_day_groups",
    19: "stored distances and map lines: location_hours, location_stay_shapes and their triggers",
    20: "day type names: ml_day_groups gains name",
}
CURRENT_SCHEMA_VERSION = max(SCHEMA_HISTORY)
SCHEMA_VERSION_NOTE = SCHEMA_HISTORY[CURRENT_SCHEMA_VERSION]


@dataclass
class SchemaVersionRecord:
    version: int
    note: str


class SchemaVersionTable(BaseTable[SchemaVersionRecord]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS schema_version (
                    version     INTEGER PRIMARY KEY,
                    applied_at  TEXT NOT NULL
                        DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
                    note        TEXT
                )
            """)
        for version, note in SCHEMA_HISTORY.items():
            self.insert(SchemaVersionRecord(version, note))

    def insert(self, record: SchemaVersionRecord) -> None:
        """Record a version. A version that is already recorded is left alone."""
        with get_conn() as conn:
            conn.execute(
                "INSERT OR IGNORE INTO schema_version (version, note) VALUES (?, ?)",
                (record.version, record.note),
            )

    def current(self) -> int:
        with get_conn(read_only=True) as conn:
            row = conn.execute("SELECT MAX(version) FROM schema_version").fetchone()
        return row[0] or 0


table = SchemaVersionTable()
