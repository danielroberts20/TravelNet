"""
database/ml/trip_states.py
~~~~~~~~~~~~~~~~~~~~~~~~~~
The types of day the trip phase model found (ml_trip_states) and the state of each day in both readings (ml_trip_days).
Days are rewritten by ml/location/phases/data.py. A state's row is kept once made, so its number and the owner's name for
it survive a retrain; what the owner said is in ml_labels (kind ml_phase_change, entity_id the state).
"""
import json
from dataclasses import dataclass

from database.base import BaseTable
from database.connection import get_conn

LABEL_KIND = "ml_phase_change"
OTHER = {"settled": "moving", "moving": "settled"}


@dataclass
class MlTripStateRecord:
    """Rows are written by save(), not through insert()."""
    pass


class MlTripStateTables(BaseTable[MlTripStateRecord]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS ml_trip_states (
                    state_id      INTEGER PRIMARY KEY,
                    proposed      TEXT NOT NULL,
                    name          TEXT,
                    default_phase TEXT NOT NULL CHECK (default_phase IN ('settled', 'moving')),
                    said_phase    TEXT CHECK (said_phase IN ('settled', 'moving')),
                    averages_json TEXT NOT NULL,
                    n_days        INTEGER NOT NULL,
                    active        INTEGER NOT NULL,
                    run_id        INTEGER,
                    updated_at    TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS ml_trip_days (
                    date       TEXT PRIMARY KEY,
                    past_state INTEGER NOT NULL,
                    full_state INTEGER NOT NULL,
                    run_id     INTEGER
                )
            """)

    def insert(self, record: MlTripStateRecord) -> None:
        pass


table = MlTripStateTables()


def states(conn) -> list[dict]:
    """Every state ever found, with `phase`: the owner's say, or else what its averages suggest."""
    cur = conn.execute("SELECT state_id, proposed, name, default_phase, said_phase, averages_json, n_days, active, "
                       "run_id FROM ml_trip_states ORDER BY state_id")
    names = [c[0] for c in cur.description]
    out = [dict(zip(names, r)) for r in cur.fetchall()]
    for s in out:
        s["averages"] = json.loads(s.pop("averages_json"))
        s["phase"] = s["said_phase"] or s["default_phase"]
    return out


def apply_answers(conn) -> None:
    """Put the owner's live answers on the states. The caller commits."""
    said = {}
    for state, value, detail in conn.execute(
            "SELECT entity_id, value, detail_json FROM ml_labels WHERE kind = ? AND superseded_by IS NULL "
            "AND json_extract(detail_json, '$.phase') = 'state' ORDER BY id", (LABEL_KIND,)):
        d = json.loads(detail)
        said[state] = (d.get("name"), d.get("is"))
    conn.execute("UPDATE ml_trip_states SET name = NULL, said_phase = NULL")
    conn.executemany("UPDATE ml_trip_states SET name = ?, said_phase = ? WHERE state_id = ?",
                     [(name, is_, state) for state, (name, is_) in said.items()])


def save(conn, found: list[dict], days: dict[int, int], run_id) -> None:
    """The states of the serving fit. One no longer found stays, marked inactive. The caller commits."""
    conn.execute("UPDATE ml_trip_states SET active = 0, n_days = 0")
    conn.executemany(
        "INSERT INTO ml_trip_states (state_id, proposed, default_phase, averages_json, n_days, active, run_id) "
        "VALUES (?, ?, ?, ?, ?, 1, ?) ON CONFLICT (state_id) DO UPDATE SET proposed = excluded.proposed, "
        "default_phase = excluded.default_phase, averages_json = excluded.averages_json, n_days = excluded.n_days, "
        "active = 1, run_id = excluded.run_id, updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')",
        [(s["state"], s["proposed"], s["default_phase"], json.dumps(s["averages"]), days.get(s["state"], 0), run_id)
         for s in found])
    apply_answers(conn)
