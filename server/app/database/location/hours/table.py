"""
database/location/hours/table.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
location_hours: each finished UTC hour of GPS, summed up: how far the phone moved and the simplified map line.
location_stay_shapes: where the phone actually was during each finished visit.

They exist so the Dashboard can answer without reading tens of thousands of GPS points on every request. Derived data
only, written by build.py. Each row depends on nothing outside its own hour or visit, so when a fix or a noise flag
changes, triggers delete the rows it touches and the next refresh writes them again. A missing row is never an error:
the Dashboard reads the raw points for that hour or visit instead.

Deleting rows loses nothing. Dropping a table would break uploads, because the triggers write to it: drop them first.
"""
from dataclasses import dataclass

from database.base import BaseTable
from database.connection import get_conn


@dataclass
class LocationHourRecord:
    """Rows are written by build.py, not through insert()."""
    pass


def _forget(ts: str) -> str:
    """Delete what a point at ``ts`` counts towards. An Overland fix hides Shortcuts points up to 3 minutes away
    (location_unified), which can be in the next hour or visit."""
    before, after = (f"strftime('%Y-%m-%dT%H:%M:%SZ', {ts}, '{m} minutes')" for m in ("-3", "+3"))
    return (f"DELETE FROM location_hours WHERE hour IN (substr({ts}, 1, 13), substr({before}, 1, 13), substr({after}, 1, 13)); "
            f"DELETE FROM location_stay_shapes WHERE departed_at >= {before} AND arrived_at <= {after};")


def _fix(row: str) -> str:
    return _forget(f"(SELECT timestamp FROM location_overland WHERE id = {row}.overland_id)")


_TRIGGERS = {
    "trg_location_hours_fix_added": f"AFTER INSERT ON location_overland BEGIN {_forget('NEW.timestamp')} END",
    "trg_location_hours_fix_edited": ("AFTER UPDATE OF timestamp, latitude, longitude, horizontal_accuracy ON location_overland "
                                      f"BEGIN {_forget('OLD.timestamp')} {_forget('NEW.timestamp')} END"),
    "trg_location_hours_fix_deleted": f"AFTER DELETE ON location_overland BEGIN {_forget('OLD.timestamp')} END",
    "trg_location_hours_noise_added": f"AFTER INSERT ON location_noise BEGIN {_fix('NEW')} END",
    "trg_location_hours_noise_deleted": f"AFTER DELETE ON location_noise BEGIN {_fix('OLD')} END",
    "trg_location_hours_shortcut_added": f"AFTER INSERT ON location_shortcuts BEGIN {_forget('NEW.timestamp')} END",
    "trg_location_hours_shortcut_edited": ("AFTER UPDATE OF timestamp, latitude, longitude ON location_shortcuts "
                                           f"BEGIN {_forget('OLD.timestamp')} {_forget('NEW.timestamp')} END"),
    "trg_location_hours_shortcut_deleted": f"AFTER DELETE ON location_shortcuts BEGIN {_forget('OLD.timestamp')} END",
}


class LocationHoursTables(BaseTable[LocationHourRecord]):

    def init(self) -> None:
        """The tables and their triggers. The Overland, Shortcuts and noise tables must exist first."""
        with get_conn() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS location_hours (
                    hour       TEXT PRIMARY KEY,   -- UTC, YYYY-MM-DDTHH
                    points     INTEGER NOT NULL,   -- points the map counts, Shortcuts included; 0 = a silent hour
                    path_m     REAL NOT NULL,      -- distance between this hour's own good fixes (the recorded track)
                    first_ts   TEXT,               -- its first and last good fix, to join it to the hours around it
                    first_lat  REAL,
                    first_lon  REAL,
                    last_ts    TEXT,
                    last_lat   REAL,
                    last_lon   REAL,
                    track      TEXT NOT NULL       -- simplified cleaned line: [[seconds into the hour, lat, lon], ...]
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS location_stay_shapes (
                    visit_id     INTEGER PRIMARY KEY,   -- place_visits.id
                    visit_key    TEXT NOT NULL,         -- the visit as it was when this was worked out; a mismatch means stale
                    arrived_at   TEXT NOT NULL,
                    departed_at  TEXT NOT NULL,
                    point_count  INTEGER NOT NULL,
                    latitude     REAL NOT NULL,         -- mean of the recorded points inside the place
                    longitude    REAL NOT NULL,
                    radius_m     INTEGER NOT NULL       -- holds 80% of them
                )
            """)
            conn.execute("CREATE INDEX IF NOT EXISTS idx_stay_shapes_departed ON location_stay_shapes(departed_at)")
            for name, body in _TRIGGERS.items():
                conn.execute(f"DROP TRIGGER IF EXISTS {name}")
                conn.execute(f"CREATE TRIGGER {name} {body}")

    def insert(self, record: LocationHourRecord) -> None:
        pass


table = LocationHoursTables()
