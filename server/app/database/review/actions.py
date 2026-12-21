"""
database/review/actions.py
~~~~~~~~~~~~~~~~~~~~~~~~~~
The audit log of the review queue: one row for every decision about an item, manual or automatic, with the values
before and after, so any decision can be read back and undone.

``before`` and ``after`` are JSON objects. They always hold the item's queue state (status, resolution, snooze,
deferral) and, when the action edited a money row, a ``ledger`` object with the old and new column values. ``snapshot``
is the path of the database backup taken before a ledger write (NULL when nothing was written to a money row).

An undo is itself a row (action ``undo``, ``undoes`` pointing at the action it reversed); the reversed row gets
``undone_at`` and ``undone_by``. Rows are never deleted.
"""

import json
from dataclasses import dataclass
from datetime import datetime, timezone

from database.base import BaseTable
from database.connection import get_conn

ACTORS = ("manual", "rule", "auto")

_DDL = """
    CREATE TABLE IF NOT EXISTS review_actions (
        id          INTEGER PRIMARY KEY AUTOINCREMENT,
        item_id     INTEGER NOT NULL REFERENCES review_queue(id),
        action      TEXT NOT NULL,
        actor       TEXT NOT NULL DEFAULT 'manual' CHECK (actor IN ('manual', 'rule', 'auto')),
        params      TEXT,
        note        TEXT,
        before      TEXT,
        after       TEXT,
        snapshot    TEXT,
        undoes      INTEGER REFERENCES review_actions(id),
        undone_at   TEXT,
        undone_by   INTEGER REFERENCES review_actions(id),
        batch_id    TEXT,
        created_at  TEXT NOT NULL
    )
"""

_INDEXES = ["CREATE INDEX IF NOT EXISTS idx_review_actions_item ON review_actions(item_id, id)"]
_LATE_INDEXES = ["CREATE INDEX IF NOT EXISTS idx_review_actions_batch ON review_actions(batch_id)"]   # after the batch_id column exists


@dataclass
class ReviewActionRecord:
    item_id: int
    action: str
    actor: str = "manual"
    params: dict | None = None
    note: str | None = None
    before: dict | None = None
    after: dict | None = None
    snapshot: str | None = None


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _dump(v):
    return json.dumps(v, default=str) if v is not None else None


def _row(r) -> dict:
    d = dict(r)
    for k in ("params", "before", "after"):
        d[k] = json.loads(d[k]) if d.get(k) else None
    return d


class ReviewActionsTable(BaseTable[ReviewActionRecord]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute(_DDL)
            have = {r[1] for r in conn.execute("PRAGMA table_info(review_actions)").fetchall()}
            if "batch_id" not in have:            # added by bulk apply (phase 3)
                conn.execute("ALTER TABLE review_actions ADD COLUMN batch_id TEXT")
            for idx in _INDEXES + _LATE_INDEXES:
                conn.execute(idx)

    def insert(self, record: ReviewActionRecord) -> None:
        with get_conn() as conn:
            self.log(conn, record.item_id, record.action, record.actor, record.params, record.note, record.before,
                     record.after, record.snapshot)

    def log(self, conn, item_id: int, action: str, actor: str = "manual", params: dict | None = None,
            note: str | None = None, before: dict | None = None, after: dict | None = None,
            snapshot: str | None = None, undoes: int | None = None, batch_id: str | None = None) -> int:
        """Write one audit row on the caller's connection (the caller commits). Returns its id."""
        if actor not in ACTORS:
            raise ValueError(f"unknown actor {actor!r}")
        cur = conn.execute(
            "INSERT INTO review_actions (item_id, action, actor, params, note, before, after, snapshot, undoes, batch_id, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (item_id, action, actor, _dump(params), note, _dump(before), _dump(after), snapshot, undoes, batch_id, _now()),
        )
        return cur.lastrowid

    def get(self, conn, action_id: int) -> dict | None:
        r = conn.execute("SELECT * FROM review_actions WHERE id = ?", (action_id,)).fetchone()
        return _row(r) if r else None

    def history(self, conn, item_id: int) -> list[dict]:
        rows = conn.execute("SELECT * FROM review_actions WHERE item_id = ? ORDER BY id", (item_id,)).fetchall()
        return [_row(r) for r in rows]

    def latest_live(self, conn, item_id: int) -> dict | None:
        """The newest action on the item that is neither an undo nor already undone: the only one that can be undone."""
        r = conn.execute(
            "SELECT * FROM review_actions WHERE item_id = ? AND action NOT IN ('undo', 'wake', 'auto_resolve') AND undone_at IS NULL "
            "ORDER BY id DESC LIMIT 1", (item_id,)).fetchone()
        return _row(r) if r else None

    def mark_undone(self, conn, action_id: int, undo_id: int) -> None:
        conn.execute("UPDATE review_actions SET undone_at = ?, undone_by = ? WHERE id = ?", (_now(), undo_id, action_id))


table = ReviewActionsTable()
