"""
database/location/visit_sub_places/table.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Which sub-places a visit touched, and when.

One row per stretch of time spent at a sub-place during a parent visit
(place_visits). ``source`` says where the row came from:

  auto   — inferred from GPS when the visit closed (sub_places/attribution.py)
  manual — added by hand on the Places page
  merge  — a visit of a place that was merged into a larger one; the old
           visit's own times, kept so the history still says where you were

Rows are never deleted (immutability convention): removing one sets
``removed_at``. Readers filter ``removed_at IS NULL``. ``removed_reason`` is
'rescan' when the nightly rescan dropped its own ``auto`` row, and NULL when a
person removed it; the rescan never brings the latter back.
"""

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Optional

from database.base import BaseTable
from database.connection import get_conn, to_iso_str

SOURCES = ("auto", "manual", "merge")

_SELECT = """
    SELECT vsp.id, vsp.visit_id, vsp.sub_place_id, sp.name AS sub_place_name,
           vsp.arrived_at, vsp.departed_at, vsp.duration_mins, vsp.source,
           vsp.created_at, vsp.removed_at, vsp.confidence
    FROM visit_sub_places vsp
    JOIN sub_places sp ON sp.id = vsp.sub_place_id
"""


@dataclass
class VisitSubPlaceRecord:
    visit_id: int
    sub_place_id: int
    source: str
    arrived_at: Optional[str] = None
    departed_at: Optional[str] = None
    duration_mins: Optional[int] = None
    confidence: Optional[float] = None   # auto rows only, 0 to 1


def duration_between(arrived_at: Optional[str], departed_at: Optional[str]) -> Optional[int]:
    if not arrived_at or not departed_at:
        return None
    a = datetime.fromisoformat(arrived_at.replace("Z", "+00:00"))
    d = datetime.fromisoformat(departed_at.replace("Z", "+00:00"))
    return max(0, int((d - a).total_seconds() // 60))


def insert_with(conn, record: VisitSubPlaceRecord) -> Optional[int]:
    """Insert on an existing connection (so a merge stays one transaction).
    Returns the new id, or None if the same (visit, sub-place, arrival) row exists."""
    if record.source not in SOURCES:
        raise ValueError(f"source must be one of {SOURCES}")
    duration = record.duration_mins
    if duration is None:
        duration = duration_between(record.arrived_at, record.departed_at)
    cur = conn.execute("""
        INSERT OR IGNORE INTO visit_sub_places
            (visit_id, sub_place_id, arrived_at, departed_at, duration_mins, source, created_at, confidence)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    """, (record.visit_id, record.sub_place_id, record.arrived_at, record.departed_at,
          duration, record.source, to_iso_str(datetime.now(timezone.utc)), record.confidence))
    return cur.lastrowid if cur.rowcount else None


class VisitSubPlacesTable(BaseTable[VisitSubPlaceRecord]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS visit_sub_places (
                    id            INTEGER PRIMARY KEY AUTOINCREMENT,
                    visit_id      INTEGER NOT NULL REFERENCES place_visits(id) ON DELETE CASCADE,
                    sub_place_id  INTEGER NOT NULL REFERENCES sub_places(id) ON DELETE CASCADE,
                    arrived_at    TEXT,
                    departed_at   TEXT,
                    duration_mins INTEGER,
                    source        TEXT NOT NULL CHECK (source IN ('auto', 'manual', 'merge')),
                    created_at    TEXT NOT NULL,
                    removed_at    TEXT,
                    removed_reason TEXT,
                    confidence    REAL
                );
            """)
            if "removed_reason" not in {r[1] for r in conn.execute("PRAGMA table_info(visit_sub_places)")}:
                conn.execute("ALTER TABLE visit_sub_places ADD COLUMN removed_reason TEXT")
            if "confidence" not in {r[1] for r in conn.execute("PRAGMA table_info(visit_sub_places)")}:
                conn.execute("ALTER TABLE visit_sub_places ADD COLUMN confidence REAL")
            conn.execute("""
                CREATE UNIQUE INDEX IF NOT EXISTS idx_visit_sub_places_unique
                    ON visit_sub_places(visit_id, sub_place_id, COALESCE(arrived_at, ''));
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_visit_sub_places_sub_place
                    ON visit_sub_places(sub_place_id);
            """)

    def insert(self, record: VisitSubPlaceRecord) -> Optional[int]:
        with get_conn() as conn:
            return insert_with(conn, record)

    def get(self, row_id: int) -> Optional[dict]:
        with get_conn(read_only=True) as conn:
            row = conn.execute(_SELECT + " WHERE vsp.id = ?", (row_id,)).fetchone()
        return dict(row) if row else None

    def list_for_visit(self, visit_id: int) -> list[dict]:
        with get_conn(read_only=True) as conn:
            rows = conn.execute(
                _SELECT + " WHERE vsp.visit_id = ? AND vsp.removed_at IS NULL"
                          " ORDER BY vsp.arrived_at IS NULL, vsp.arrived_at, sp.name",
                (visit_id,),
            ).fetchall()
        return [dict(r) for r in rows]

    def remove(self, row_id: int) -> bool:
        """Soft-remove. Returns True if an active row was removed."""
        with get_conn() as conn:
            cur = conn.execute(
                "UPDATE visit_sub_places SET removed_at = ? WHERE id = ? AND removed_at IS NULL",
                (to_iso_str(datetime.now(timezone.utc)), row_id),
            )
            return cur.rowcount > 0


table = VisitSubPlacesTable()
