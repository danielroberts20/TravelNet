"""
database/review/place_changes.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Which places have changed since their Location cards were last worked out.

SQLite triggers on ``known_places`` and ``sub_places`` fill it, so every way of editing a place is caught: the
Dashboard, a review card, a Shortcut, a merge, a script, or location detection adding a new place. Each row also keeps
the circle as it was or now is, so the places next to the old position are found as well as those next to the new one.
``database/review/place_refresh.py`` empties it.

Visit counts and visit times also change on ``known_places``; they are left to the nightly scan.
"""

from database.base import BaseTable
from database.connection import get_conn

_NOW = "strftime('%Y-%m-%dT%H:%M:%SZ', 'now')"
_COLUMNS = "place_id, latitude, longitude, radius_m, changed_at"

_DDL = """
    CREATE TABLE IF NOT EXISTS place_changes (
        id         INTEGER PRIMARY KEY AUTOINCREMENT,
        place_id   INTEGER NOT NULL,
        latitude   REAL,
        longitude  REAL,
        radius_m   REAL,
        changed_at TEXT NOT NULL
    )
"""

_PLACE_FIELDS = ("label", "latitude", "longitude", "radius_m", "deleted_at", "merged_into")
_SUB_FIELDS = ("known_place_id", "name", "latitude", "longitude", "radius_m", "archived_at")


def _place(row: str) -> str:
    return (f"INSERT INTO place_changes ({_COLUMNS}) "
            f"VALUES ({row}.id, {row}.latitude, {row}.longitude, {row}.radius_m, {_NOW});")


def _parents(*ids: str) -> str:
    """A sub-place changes what its parent place's cards say."""
    return (f"INSERT INTO place_changes ({_COLUMNS}) SELECT id, latitude, longitude, radius_m, {_NOW} "
            f"FROM known_places WHERE id IN ({', '.join(ids)});")


def _differs(fields) -> str:
    return " OR ".join(f"OLD.{f} IS NOT NEW.{f}" for f in fields)


_TRIGGERS = {
    "trg_place_change_added": f"AFTER INSERT ON known_places BEGIN {_place('NEW')} END",
    "trg_place_change_edited": (f"AFTER UPDATE OF {', '.join(_PLACE_FIELDS)} ON known_places "
                                f"WHEN {_differs(_PLACE_FIELDS)} BEGIN {_place('OLD')} {_place('NEW')} END"),
    "trg_place_change_sub_added": f"AFTER INSERT ON sub_places BEGIN {_parents('NEW.known_place_id')} END",
    "trg_place_change_sub_edited": (f"AFTER UPDATE OF {', '.join(_SUB_FIELDS)} ON sub_places "
                                    f"WHEN {_differs(_SUB_FIELDS)} "
                                    f"BEGIN {_parents('OLD.known_place_id', 'NEW.known_place_id')} END"),
    "trg_place_change_sub_deleted": f"AFTER DELETE ON sub_places BEGIN {_parents('OLD.known_place_id')} END",
}


class PlaceChangesTable(BaseTable[int]):

    def init(self) -> None:
        """The table and its triggers. ``known_places`` and ``sub_places`` must exist first."""
        with get_conn() as conn:
            conn.execute(_DDL)
            for name, body in _TRIGGERS.items():
                conn.execute(f"DROP TRIGGER IF EXISTS {name}")
                conn.execute(f"CREATE TRIGGER {name} {body}")

    def insert(self, record: int) -> None:
        """Mark one place by id, for a change the triggers cannot see."""
        with get_conn() as conn:
            conn.execute(f"INSERT INTO place_changes ({_COLUMNS}) SELECT id, latitude, longitude, radius_m, {_NOW} "
                         "FROM known_places WHERE id = ?", (record,))


table = PlaceChangesTable()
