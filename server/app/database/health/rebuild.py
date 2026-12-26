"""
database/health/rebuild.py
~~~~~~~~~~~~~~~~~~~~~~~~~~
TEMPORARY. A second set of health tables, filled month by month from manual Health Auto Export uploads
(POST /upload/health/rebuild), compared with the live ones and then swapped in. Delete this module, the route and its
allow-list entry after the swap.

The tables are copies of the live ones (columns and indexes), created on the first upload. Nothing else reads them.

Compare, read-only, inside the API container:

    python -m database.health.rebuild                       # per month and metric
    python -m database.health.rebuild --metric "Step Count"  # each day of one metric
"""

from __future__ import annotations

import argparse
import logging
import re
import sqlite3
from bisect import bisect_right
from collections import defaultdict
from datetime import date

from database.connection import get_conn
from database.health.replace import LIVE, HealthTables
from upload.health.constants import METRIC_AGGREGATION

logger = logging.getLogger(__name__)

REBUILD = HealthTables("health_quantity_rebuild", "health_heart_rate_rebuild", "health_sleep_rebuild")
PAIRS = ((LIVE.quantity, REBUILD.quantity), (LIVE.heart_rate, REBUILD.heart_rate), (LIVE.sleep, REBUILD.sleep))

DIFFERENT = 0.02            # a day counts as different when old and new are further apart than this share
NOT_ASLEEP = ("Awake", "In Bed")


def ensure_tables(conn: sqlite3.Connection) -> None:
    """Create the rebuild tables and their indexes from the live tables' own definitions, if they are not there."""
    for live, new in PAIRS:
        if conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (new,)).fetchone():
            continue
        statements = conn.execute(
            "SELECT type, sql FROM sqlite_master WHERE tbl_name = ? AND type IN ('table', 'index') AND sql IS NOT NULL "
            "ORDER BY type = 'index'", (live,)
        ).fetchall()
        if not statements:
            raise RuntimeError(f"{live} does not exist")
        for kind, sql in statements:
            if kind == "table":
                sql = re.sub(rf"\b{live}\b", new, sql, count=1)
            else:
                sql = re.sub(r"(INDEX\s+)(\w+)", r"\1\2_rebuild", sql, count=1)
                sql = re.sub(rf"(\bON\s+){live}\b", rf"\g<1>{new}", sql, count=1)
            conn.execute(sql)
    conn.commit()


def load(data: dict) -> None:
    """Background task for one manual export: the normal ingest, into the rebuild tables."""
    from upload.health.processing import handle_health_upload

    conn = get_conn()
    try:
        ensure_tables(conn)
    finally:
        conn.close()
    handle_health_upload(data, tables=REBUILD)


# --- comparison ------------------------------------------------------------------------------------------------------

def _day_finder(conn):
    """UTC timestamp → the local day it falls in (the daily summary's windows; the UTC date outside them)."""
    windows = conn.execute("SELECT utc_start, utc_end, date FROM daily_summary ORDER BY utc_start").fetchall()
    starts = [w[0] for w in windows]

    def day(ts: str) -> str:
        i = bisect_right(starts, ts) - 1
        return windows[i][2] if i >= 0 and ts < windows[i][1] else ts[:10]

    return day


def daily_values(conn: sqlite3.Connection, tables: HealthTables) -> dict[tuple[str, str], float]:
    """{(metric, day): value}. Totals are added up, rates averaged, one source per timestamp (Watch first)."""
    day = _day_finder(conn)
    values: dict[tuple[str, str], float] = {}

    readings: dict[tuple[str, str], list[float]] = defaultdict(list)
    seen = set()
    for metric, ts, value in conn.execute(
        f"SELECT metric, timestamp, value FROM {tables.quantity} ORDER BY metric, timestamp, "
        f"CASE WHEN source LIKE '%Watch%' THEN 0 WHEN source LIKE '%iPhone%' THEN 1 ELSE 2 END"
    ):
        if (metric, ts) not in seen:
            seen.add((metric, ts))
            readings[(metric, day(ts))].append(value)
    for (metric, d), found in readings.items():
        summed = "sum" in METRIC_AGGREGATION.get(metric, {}).values()
        values[(metric, d)] = sum(found) if summed else sum(found) / len(found)

    for ts, low, high in conn.execute(f"SELECT timestamp, min_bpm, max_bpm FROM {tables.heart_rate}"):
        d = day(ts)
        values[("Heart Rate min", d)] = min(low, values.get(("Heart Rate min", d), low))
        values[("Heart Rate max", d)] = max(high, values.get(("Heart Rate max", d), high))

    for ts, stage, hours in conn.execute(f"SELECT start_ts, stage, duration_hr FROM {tables.sleep}"):
        if stage not in NOT_ASLEEP:
            key = ("Sleep hours", day(ts))
            values[key] = values.get(key, 0) + hours
    return values


def _differs(old: float | None, new: float | None) -> bool:
    if old is None or new is None:
        return True
    return abs(new - old) > DIFFERENT * max(abs(old), 1e-9)


def compare(conn: sqlite3.Connection) -> list[dict]:
    """One row per metric and day, over the days the rebuild tables hold anything for."""
    old, new = daily_values(conn, LIVE), daily_values(conn, REBUILD)
    covered = {d for _, d in new}
    keys = sorted(k for k in set(old) | set(new) if k[1] in covered)
    return [{"metric": m, "day": d, "old": old.get((m, d)), "new": new.get((m, d)),
             "differs": _differs(old.get((m, d)), new.get((m, d)))} for m, d in keys]


def by_month(rows: list[dict]) -> list[dict]:
    months: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for r in rows:
        months[(r["day"][:7], r["metric"])].append(r)
    out = []
    for (month, metric), found in sorted(months.items()):
        out.append({
            "month": month, "metric": metric,
            "old_days": sum(r["old"] is not None for r in found), "new_days": sum(r["new"] is not None for r in found),
            "old": sum(r["old"] or 0 for r in found), "new": sum(r["new"] or 0 for r in found),
            "different_days": sum(r["differs"] for r in found),
        })
    return out


def _main() -> None:
    parser = argparse.ArgumentParser(description="Compare the rebuild health tables with the live ones (read-only).")
    parser.add_argument("--metric", help="show each day of this metric")
    args = parser.parse_args()
    conn = get_conn(read_only=True)
    try:
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE name = ?", (REBUILD.quantity,)).fetchone():
            print("Nothing has been uploaded to the rebuild tables yet.")
            return
        rows = compare(conn)
    finally:
        conn.close()
    days = sorted({r["day"] for r in rows})
    if not days:
        print("The rebuild tables are empty.")
        return
    print(f"Rebuild tables cover {len(days)} days, {days[0]} to {days[-1]} "
          f"({(date.fromisoformat(days[-1]) - date.fromisoformat(days[0])).days + 1 - len(days)} missing in between)")

    def number(v):
        return "-" if v is None else f"{v:.1f}"

    if args.metric:
        for r in rows:
            if r["metric"] == args.metric:
                print(f"{r['day']}  old {number(r['old']):>10}  new {number(r['new']):>10}  {'*' if r['differs'] else ''}")
        return
    print(f"{'month':8} {'metric':34} {'days old/new':>12} {'sum old':>12} {'sum new':>12} {'different':>9}")
    for r in by_month(rows):
        print(f"{r['month']:8} {r['metric'][:34]:34} {r['old_days']:>5} /{r['new_days']:>5} {r['old']:>12.1f} "
              f"{r['new']:>12.1f} {r['different_days']:>9}")


if __name__ == "__main__":
    _main()
