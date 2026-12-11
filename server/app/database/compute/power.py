"""
database/compute/power.py
~~~~~~~~~~~~~~~~~~~~~~~~~
compute_power: one row per wake of the GPU PC (or per lease/shutdown request made while no wake is recorded).

Replaces the old /tmp/last_wol_sent file, which a container recreate wiped (making the PC's boot script treat a real
wake as a physical boot). The newest row is the current one. Logic: compute/power.py.
"""

from dataclasses import dataclass

from database.base import BaseTable
from database.connection import get_conn


@dataclass
class ComputePowerRecord:
    """Rows are written by compute/power.py, not through insert()."""
    pass


class ComputePowerTable(BaseTable[ComputePowerRecord]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS compute_power (
                    id                     INTEGER PRIMARY KEY,
                    woken_at               TEXT,
                    source                 TEXT NOT NULL,
                    lease_until            TEXT,
                    lease_reason           TEXT,
                    lease_set_at           TEXT,
                    shutdown_requested_at  TEXT,
                    shutdown_source        TEXT,
                    last_heartbeat_at      TEXT,
                    last_heartbeat_json    TEXT,
                    booted_at              TEXT,
                    notified_json          TEXT NOT NULL DEFAULT '{}',
                    created_at             TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
                )
            """)
            # Tables made before the shutdown source was recorded.
            cols = {r[1] for r in conn.execute("PRAGMA table_info(compute_power)")}
            if "shutdown_source" not in cols:
                conn.execute("ALTER TABLE compute_power ADD COLUMN shutdown_source TEXT")

    def insert(self, record: ComputePowerRecord) -> None:
        pass


table = ComputePowerTable()
