"""
database/review/queue.py
~~~~~~~~~~~~~~~~~~~~~~~~
The review queue: one list of things the owner should look at, shared by the Finance, Location and Health hubs.

Anything that finds something worth a human glance adds an item: a transaction whose amount is far from the usual
for that merchant, a place with no name, an implausible heart-rate spike, an API-versus-upload mismatch. The hubs read
the queue and the owner resolves or dismisses each item.

Items are identified by (domain, kind, ref_key). ``ref_key`` is whatever makes the item the same item next time, such
as ``"<id>|<source>|<currency>"`` for a transaction. Adding an item that already exists does nothing, and that includes
items the owner has resolved or dismissed: a dismissed item is never raised again by the same finder.

``payload`` is a small JSON object for the hub to show (names, amounts, the thing to compare). It must not hold
secrets. Kinds are free text; the ones in use are listed in the docs (Dashboard hubs page).
"""

import json
from dataclasses import dataclass
from datetime import datetime, timezone

from database.base import BaseTable
from database.connection import get_conn

DOMAINS = ("finance", "location", "health")
STATUS_OPEN = "open"
STATUS_RESOLVED = "resolved"
STATUS_DISMISSED = "dismissed"
CLOSED_STATUSES = (STATUS_RESOLVED, STATUS_DISMISSED)


@dataclass
class ReviewItem:
    domain: str
    kind: str
    ref_key: str
    title: str
    payload: dict | None = None


_DDL = """
    CREATE TABLE IF NOT EXISTS review_queue (
        id          INTEGER PRIMARY KEY AUTOINCREMENT,
        domain      TEXT NOT NULL CHECK (domain IN ('finance', 'location', 'health')),
        kind        TEXT NOT NULL,
        ref_key     TEXT NOT NULL,
        title       TEXT NOT NULL,
        payload     TEXT,
        status      TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'resolved', 'dismissed')),
        resolution  TEXT,
        created_at  TEXT NOT NULL,
        resolved_at TEXT,
        UNIQUE (domain, kind, ref_key)
    )
"""

# Columns added by the review overhaul (docs: review overhaul plan). init() adds any that an older database lacks.
_ADDED_COLUMNS = [
    ("severity", "REAL"),             # money at stake in GBP, or NULL; orders the inbox
    ("suggested_action", "TEXT"),     # the action id the card pre-selects
    ("confidence", "TEXT"),           # high | medium | low
    ("reason_code", "TEXT"),          # why the suggestion was made (machine-readable)
    ("group_key", "TEXT"),            # pattern signature, used for grouping in phase 3
    ("snoozed_until", "TEXT"),        # ISO date, or "upload>YYYY-MM-DD" (wakes when newer statement rows arrive)
    ("deferred_at", "TEXT"),          # "ask me later": sorts to the bottom without deciding
    ("resolved_by", "TEXT"),          # manual | rule | auto
    ("explanation", "TEXT"),          # JSON: the generated text and evidence, stored so it does not change under you
]

_INDEXES = [
    "CREATE INDEX IF NOT EXISTS idx_review_queue_open ON review_queue(domain, status, created_at)",
]


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _row(r) -> dict:
    d = dict(r)
    d["payload"] = json.loads(d["payload"]) if d.get("payload") else None
    if d.get("explanation"):
        d["explanation"] = json.loads(d["explanation"])
    return d


class ReviewQueueTable(BaseTable[ReviewItem]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute(_DDL)
            have = {r[1] for r in conn.execute("PRAGMA table_info(review_queue)").fetchall()}
            for name, decl in _ADDED_COLUMNS:
                if name not in have:
                    conn.execute(f"ALTER TABLE review_queue ADD COLUMN {name} {decl}")
            for idx in _INDEXES:
                conn.execute(idx)

    def insert(self, record: ReviewItem) -> None:
        self.add(record.domain, record.kind, record.ref_key, record.title, record.payload)

    def refresh(self, item_id: int, title: str, payload: dict, conn) -> None:
        """Bring an open item up to date, for a finder whose evidence grows. Closed items are left alone."""
        conn.execute("UPDATE review_queue SET title = ?, payload = ? WHERE id = ? AND status = 'open'",
                     (title, json.dumps(payload), item_id))

    def add(self, domain: str, kind: str, ref_key: str, title: str, payload: dict | None = None, conn=None) -> int | None:
        """Raise one item. Returns its id, or None if that (domain, kind, ref_key) already exists in any state.

        Pass ``conn`` to share a transaction with the caller; otherwise the item is written on its own.
        """
        if domain not in DOMAINS:
            raise ValueError(f"unknown review domain {domain!r}")
        sql = (
            "INSERT OR IGNORE INTO review_queue (domain, kind, ref_key, title, payload, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?)"
        )
        args = (domain, kind, ref_key, title, json.dumps(payload) if payload is not None else None, _now())
        if conn is not None:
            cur = conn.execute(sql, args)
            return cur.lastrowid if cur.rowcount else None
        with get_conn() as c:
            cur = c.execute(sql, args)
            return cur.lastrowid if cur.rowcount else None

    def list(self, domain: str | None = None, kind: str | None = None, status: str | None = STATUS_OPEN,
             limit: int = 100, offset: int = 0, order: str = "created", snoozed: str = "hide") -> list[dict]:
        """List items. ``order``: "created" (newest first, the original behaviour) or "severity" (money at stake, then
        age; "ask me later" items last). ``snoozed``: "hide" (default), "only" or "show"."""
        where, args = [], []
        for col, val in (("domain", domain), ("kind", kind), ("status", status)):
            if val:
                where.append(f"{col} = ?")
                args.append(val)
        if snoozed == "hide":
            where.append("snoozed_until IS NULL")
        elif snoozed == "only":
            where.append("snoozed_until IS NOT NULL")
        clause = f"WHERE {' AND '.join(where)}" if where else ""
        by = ("deferred_at IS NOT NULL, COALESCE(severity, 0) DESC, created_at ASC, id ASC" if order == "severity"
              else "created_at DESC, id DESC")
        with get_conn(read_only=True) as conn:
            rows = conn.execute(
                f"SELECT * FROM review_queue {clause} ORDER BY {by} LIMIT ? OFFSET ?",
                (*args, limit, offset),
            ).fetchall()
        return [_row(r) for r in rows]

    def counts(self) -> dict:
        """Open items as {domain: {"total": n, "kinds": {kind: n}}}. Every domain is present, even at zero."""
        out = {d: {"total": 0, "kinds": {}, "snoozed": 0} for d in DOMAINS}
        with get_conn(read_only=True) as conn:
            rows = conn.execute(
                "SELECT domain, kind, snoozed_until IS NOT NULL AS snz, COUNT(*) AS n FROM review_queue "
                "WHERE status = 'open' GROUP BY domain, kind, snz"
            ).fetchall()
        for r in rows:
            if r["snz"]:
                out[r["domain"]]["snoozed"] += r["n"]
                continue
            out[r["domain"]]["total"] += r["n"]
            out[r["domain"]]["kinds"][r["kind"]] = r["n"]
        return out

    def close(self, item_id: int, status: str, resolution: str | None = None, resolved_by: str = "manual") -> dict | None:
        """Resolve or dismiss an item. Returns the updated item, or None if there is no such id."""
        if status not in CLOSED_STATUSES:
            raise ValueError(f"cannot close an item as {status!r}")
        with get_conn() as conn:
            cur = conn.execute(
                "UPDATE review_queue SET status = ?, resolution = ?, resolved_at = ?, resolved_by = ?, "
                "snoozed_until = NULL WHERE id = ?",
                (status, resolution, _now(), resolved_by, item_id),
            )
            if not cur.rowcount:
                return None
            return _row(conn.execute("SELECT * FROM review_queue WHERE id = ?", (item_id,)).fetchone())

    def reopen(self, item_id: int) -> dict | None:
        with get_conn() as conn:
            cur = conn.execute(
                "UPDATE review_queue SET status = 'open', resolution = NULL, resolved_at = NULL, resolved_by = NULL WHERE id = ?",
                (item_id,)
            )
            if not cur.rowcount:
                return None
            return _row(conn.execute("SELECT * FROM review_queue WHERE id = ?", (item_id,)).fetchone())


table = ReviewQueueTable()
