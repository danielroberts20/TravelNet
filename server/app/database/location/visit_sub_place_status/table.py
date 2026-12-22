"""
database/location/visit_sub_place_status/table.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Whether the sub-place of a visit is known, one row per closed visit of a place
that has sub-places. Written by the nightly rescan (sub_places/rescan.py).

  resolved  — at least one active visit_sub_places row
  unsure    — partial evidence, or two sub-places fit equally well
  unknown   — the place has sub-places and nothing matched
  n/a       — the visit is too short to judge
  dismissed — the owner said "just the place"; the rescan never overwrites it
              unless a sub-place row appears

The visit itself always stays a visit to the parent place.
"""

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Optional

from database.base import BaseTable
from database.connection import get_conn, to_iso_str

STATUSES = ("resolved", "unsure", "unknown", "n/a", "dismissed")


@dataclass
class VisitSubPlaceStatusRecord:
    visit_id: int
    status: str
    reason: Optional[str] = None


def upsert_with(conn, record: VisitSubPlaceStatusRecord) -> bool:
    """Write on an existing connection. Returns False when nothing changed."""
    if record.status not in STATUSES:
        raise ValueError(f"status must be one of {STATUSES}")
    cur = conn.execute("""
        INSERT INTO visit_sub_place_status (visit_id, status, reason, evaluated_at)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(visit_id) DO UPDATE SET
            status = excluded.status, reason = excluded.reason, evaluated_at = excluded.evaluated_at
        WHERE status != excluded.status OR reason IS NOT excluded.reason
    """, (record.visit_id, record.status, record.reason, to_iso_str(datetime.now(timezone.utc))))
    return cur.rowcount > 0


class VisitSubPlaceStatusTable(BaseTable[VisitSubPlaceStatusRecord]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS visit_sub_place_status (
                    visit_id     INTEGER PRIMARY KEY REFERENCES place_visits(id) ON DELETE CASCADE,
                    status       TEXT NOT NULL CHECK (status IN ('resolved', 'unsure', 'unknown', 'n/a', 'dismissed')),
                    reason       TEXT,
                    evaluated_at TEXT NOT NULL
                );
            """)

    def insert(self, record: VisitSubPlaceStatusRecord) -> bool:
        with get_conn() as conn:
            return upsert_with(conn, record)


table = VisitSubPlaceStatusTable()
