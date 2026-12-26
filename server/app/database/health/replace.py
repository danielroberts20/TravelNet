"""
database/health/replace.py
~~~~~~~~~~~~~~~~~~~~~~~~~~
A newer upload replaces what is stored for the same metric and time span, whatever the source label.

The phone re-sends yesterday and today in full, so a later upload is the better copy: late Watch samples change
an hour that was already stored. Rows are compared first and only what differs is written, so sending the same
file twice changes nothing (ids, created_at and place_id stay).

Time spans:
  - quantity and heart rate: for an hourly summary, everything from its first hour to the end of its last. Otherwise
    only the buckets that hold an incoming reading (see ``replaced_spans``). Nothing outside is touched.
  - sleep: each unbroken run of incoming segments. A stored segment is removed only if it lies inside a run.
    Segments removed through the sleep overlap review are not stored again.

Every function takes the table name, so the same ingest can fill a second set of tables (see ``HealthTables``).
Each call is one transaction.
"""

from __future__ import annotations

import json
import sqlite3
from bisect import bisect_right
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

HOUR = 3600
SLEEP_JOIN_SECONDS = 60     # stages from one night follow on from each other; a longer break ends the run


@dataclass(frozen=True)
class HealthTables:
    """Which tables an upload is written to. Table names come from code only, never from a request."""
    quantity: str = "health_quantity"
    heart_rate: str = "health_heart_rate"
    sleep: str = "health_sleep"


LIVE = HealthTables()


@dataclass
class Changes:
    """Start timestamps (ISO UTC) of the rows an upload inserted, updated or removed."""
    quantity: set[str] = field(default_factory=set)
    sleep: set[str] = field(default_factory=set)

    def __bool__(self) -> bool:
        return bool(self.quantity or self.sleep)


def iso(unix_ts: int) -> str:
    return datetime.fromtimestamp(unix_ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def is_hourly(points: list[dict]) -> bool:
    """Is this one metric as an hourly summary: only ``date``, always on the hour, at more than just midnight?

    Readings sent one by one carry start/end or odd minutes. Points all at midnight are daily figures (or too little
    to tell). Anything not clearly hourly counts as short buckets, which replaces less.
    """
    hours = set()
    for p in points:
        date = p.get("date")
        if not date:
            continue
        if "start" in p or "startDate" in p or len(date) < 19 or date[14:19] != "00:00":
            return False
        hours.add(date[11:13])
    return bool(hours - {"00"})


def replaced_spans(buckets: list[int], hourly: bool, bucket_seconds: int) -> list[tuple[str, str]]:
    """The [start, end) spans an upload of one metric replaces.

    An hourly summary lists every hour that has data between its first and last, so an hour it leaves out is empty:
    the whole range is replaced. Otherwise only the buckets that hold a reading are.
    """
    if not buckets:
        return []
    if hourly:
        return [(iso(min(buckets)), iso(max(buckets) + HOUR))]
    return [(iso(b), iso(b + bucket_seconds)) for b in buckets]


def _covered(spans: list[tuple[str, str]]):
    """A test for "is this timestamp inside one of the [start, end) spans"."""
    spans = sorted(spans)
    starts = [s for s, _ in spans]

    def inside(ts: str) -> bool:
        i = bisect_right(starts, ts) - 1
        return i >= 0 and ts < spans[i][1]

    return inside


def replace_points(conn: sqlite3.Connection, table: str, value_columns: tuple[str, ...],
                   rows: dict[tuple[str, str | None], tuple], spans: list[tuple[str, str]],
                   metric: str | None = None) -> set[str]:
    """Make the stored rows inside ``spans`` equal to ``rows`` ({(timestamp, source): values}).

    ``metric`` narrows a table that holds several metrics. Returns the timestamps that changed.
    """
    if not rows:
        return set()
    where, args = ("metric = ? AND ", (metric,)) if metric is not None else ("", ())
    columns = ", ".join(value_columns)
    conn.execute("BEGIN IMMEDIATE")
    try:
        inside = _covered(spans)
        stored = {}
        for r in conn.execute(
            f"SELECT id, timestamp, source, {columns} FROM {table} WHERE {where}timestamp >= ? AND timestamp < ?",
            (*args, min(s for s, _ in spans), max(e for _, e in spans)),
        ):
            if inside(r[1]):
                stored[(r[1], r[2] or "")] = (r[0], tuple(r[3:]))
        incoming = {(ts, source or ""): (source, values) for (ts, source), values in rows.items()}
        changed: set[str] = set()

        for key, (row_id, _) in stored.items():
            if key not in incoming:
                conn.execute(f"DELETE FROM {table} WHERE id = ?", (row_id,))
                changed.add(key[0])

        insert_cols = (("metric",) if metric is not None else ()) + ("timestamp", "source") + value_columns
        marks = ", ".join("?" * len(insert_cols))
        for key, (source, values) in incoming.items():
            if key not in stored:
                conn.execute(f"INSERT INTO {table} ({', '.join(insert_cols)}) VALUES ({marks})",
                             (*args, key[0], source, *values))
                changed.add(key[0])
            elif stored[key][1] != values:
                sets = ", ".join(f"{c} = ?" for c in value_columns)
                conn.execute(f"UPDATE {table} SET {sets} WHERE id = ?", (*values, stored[key][0]))
                changed.add(key[0])
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    return changed


def removed_by_review(conn: sqlite3.Connection) -> set[tuple[str, str, str, str]]:
    """(start_ts, end_ts, stage, source) of sleep records removed through the overlap review and not undone."""
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'review_actions'").fetchone():
        return set()
    removed = set()
    for (after,) in conn.execute(
        "SELECT after FROM review_actions WHERE undone_at IS NULL AND after LIKE '%health_sleep%'"
    ):
        ledger = (json.loads(after) or {}).get("ledger") or {}
        if ledger.get("table") == "health_sleep":
            for r in ledger.get("deleted") or []:
                removed.add((r["start_ts"], r["end_ts"], r["stage"], r.get("source") or ""))
    return removed


def _parse(ts: str) -> datetime:
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))


def _runs(segments: list[tuple]) -> list[tuple[str, str]]:
    """Merge segments that overlap or follow on from each other into (start, end) runs."""
    join = timedelta(seconds=SLEEP_JOIN_SECONDS)
    runs: list[list[str]] = []
    for start, end, *_ in sorted(segments, key=lambda s: (s[0], s[1])):
        if runs and _parse(start) <= _parse(runs[-1][1]) + join:
            runs[-1][1] = max(runs[-1][1], end)
        else:
            runs.append([start, end])
    return [(s, e) for s, e in runs]


def replace_sleep(conn: sqlite3.Connection, table: str,
                  segments: list[tuple[str, str, str, float, str | None]]) -> set[str]:
    """Store sleep segments ``(start_ts, end_ts, stage, duration_hr, source)``. Returns the start times changed."""
    if not segments:
        return set()
    conn.execute("BEGIN IMMEDIATE")
    try:
        removed = removed_by_review(conn)
        incoming = {(s[0], s[2], s[4] or ""): s for s in segments
                    if (s[0], s[1], s[2], s[4] or "") not in removed}
        changed: set[str] = set()
        if incoming:
            runs = _runs(list(incoming.values()))
            inside = _covered([(s, e) for s, e in runs])
            ends = {s: e for s, e in runs}
            starts = sorted(ends)
            stored = {}
            for r in conn.execute(
                f"SELECT id, start_ts, end_ts, stage, duration_hr, source FROM {table} "
                f"WHERE start_ts >= ? AND start_ts <= ?",
                (starts[0], max(ends.values())),
            ):
                stored[(r[1], r[3], r[5] or "")] = (r[0], r[2], r[4])

            for key, (row_id, end, _) in stored.items():
                if key in incoming or not inside(key[0]):
                    continue
                if end <= ends[starts[bisect_right(starts, key[0]) - 1]]:
                    conn.execute(f"DELETE FROM {table} WHERE id = ?", (row_id,))
                    changed.add(key[0])

            for key, (start, end, stage, duration, source) in incoming.items():
                if key not in stored:
                    conn.execute(f"INSERT INTO {table} (start_ts, end_ts, stage, duration_hr, source) "
                                 f"VALUES (?, ?, ?, ?, ?)", (start, end, stage, duration, source))
                    changed.add(start)
                elif stored[key][1:] != (end, duration):
                    conn.execute(f"UPDATE {table} SET end_ts = ?, duration_hr = ? WHERE id = ?",
                                 (end, duration, stored[key][0]))
                    changed.add(start)
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    return changed
