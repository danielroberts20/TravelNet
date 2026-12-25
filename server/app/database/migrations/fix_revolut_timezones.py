"""
database/migrations/fix_revolut_timezones.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
One-off correction of Revolut rows stored with the phone's local time labelled as UTC.

Each row is converted from the original statement text kept in ``raw``, using the timezone the phone was in when the
saved export that first held the row was uploaded. Running it again changes nothing. The GPS fix behind the row's place
and cost of living is looked up again at the true time.

    python -m database.migrations.fix_revolut_timezones            # dry run, reads only
    python -m database.migrations.fix_revolut_timezones --apply    # snapshot, correct, recalculate
"""
import argparse
import csv
import json
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from config.general import REVOLUT_BACKUP_DIR
from database.cost_of_living.queries import get_col_entry, get_uk_col_index
from database.connection import backup_db, get_conn
from database.location.geocoding import get_place_id
from database.review.unusual_spend_scan import scan
from database.transaction.states import moved_money
from database.transaction.ingest.export_zone import phone_timezone, to_utc
from database.transaction.ingest.revolut import _generate_id
from database.transaction.ingest.util import get_closest_lat_lon_by_timestamp
from scheduled_tasks.daily_summary.transactions import TRANSACTIONS_DOMAIN

TABLES = ("transactions", "transactions_manual")


def exports(folder: Path) -> tuple[dict, dict]:
    """(row id -> the first saved export holding it, export name -> when it was uploaded)."""
    first, when = {}, {}
    for f in sorted(Path(folder).glob("*.csv")):
        when[f.name] = datetime.strptime(f.stem, "%Y-%m-%d_%H-%M-%S").replace(tzinfo=timezone.utc)
        with open(f, encoding="utf-8-sig", errors="replace", newline="") as fh:
            for row in csv.DictReader(fh):
                first.setdefault(_generate_id(row), f.name)
    return first, when


def plan(conn, folder: Path) -> tuple[list[dict], Counter, dict]:
    """The rows whose stored time is wrong, with what each should be. Reads only."""
    first, when = exports(folder)
    zones = {name: phone_timezone(conn, at) for name, at in when.items()}
    changes, counts, used = [], Counter(), {}
    for table in TABLES:
        for r in conn.execute(f"SELECT id, currency, source, timestamp, raw FROM {table} WHERE source = 'revolut'").fetchall():
            counts["rows"] += 1
            name = first.get(r["id"])
            started = (json.loads(r["raw"]) or {}).get("Started Date")
            if not name or not started:
                counts["no saved export"] += 1
                continue
            new = to_utc(started, zones[name])
            u = used.setdefault(name, {"zone": zones[name].key, "rows": 0, "changed": 0})
            u["rows"] += 1
            if new == r["timestamp"]:
                continue
            u["changed"] += 1
            changes.append({"table": table, "id": r["id"], "currency": r["currency"], "source": r["source"],
                            "old": r["timestamp"], "new": new})
    return changes, counts, used


def days_holding(conn, timestamp: str) -> list[str]:
    """The daily summaries whose local day contains this moment."""
    return [r["date"] for r in conn.execute("SELECT date FROM daily_summary WHERE utc_start <= ? AND utc_end > ?",
                                            (timestamp, timestamp)).fetchall()]


def spend_moves(conn, changes: list[dict]) -> tuple[set, Counter]:
    """(every day touched, the change in each day's spend) if these corrections were made."""
    days, delta = set(), Counter()
    for c in changes:
        if c["table"] != "transactions":
            continue
        old, new = days_holding(conn, c["old"]), days_holding(conn, c["new"])
        days.update(old + new)
        row = conn.execute(f"SELECT amount_gbp FROM transactions WHERE id = ? AND currency = ? AND source = ? AND amount_gbp < 0 "
                           f"AND is_internal = 0 AND is_interest = 0 AND {moved_money()}", (c["id"], c["currency"], c["source"])).fetchone()
        if row and old != new:
            for d in old:
                delta[d] += row["amount_gbp"]
            for d in new:
                delta[d] -= row["amount_gbp"]
    return days, delta


def correct(conn, changes: list[dict]) -> None:
    """Write the corrected times, and the place and cost of living that follow from them."""
    uk = get_uk_col_index(conn)
    for c in changes:
        lat, lon = get_closest_lat_lon_by_timestamp(conn.cursor(), c["new"])
        place_id = get_place_id(lat, lon, conn=conn)
        col = get_col_entry(lat=lat, lon=lon, conn=conn)
        key = (c["id"], c["currency"], c["source"])
        gbp = conn.execute(f"SELECT amount_gbp FROM {c['table']} WHERE id = ? AND currency = ? AND source = ?", key).fetchone()["amount_gbp"]
        normalised = gbp * (uk / col["col_index"]) if col and gbp is not None else None
        conn.execute(f"UPDATE {c['table']} SET timestamp = ?, place_id = ?, col_id = ?, amount_normalised = ? "
                     "WHERE id = ? AND currency = ? AND source = ?",
                     (c["new"], place_id, col["id"] if col else None, normalised) + key)


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--apply", action="store_true", help="snapshot the database, correct the rows and recalculate")
    ap.add_argument("--folder", default=str(REVOLUT_BACKUP_DIR), help="where the saved exports are")
    args = ap.parse_args(argv)
    with get_conn(read_only=True) as conn:
        changes, counts, used = plan(conn, Path(args.folder))
        days, delta = spend_moves(conn, changes)
        moved = [d for d, v in delta.items() if abs(v) >= 0.005]
        print("rows:", dict(counts), "to correct:", len(changes))
        for name, u in sorted(used.items()):
            print(f"  export {name}: phone timezone {u['zone']}, {u['changed']} of {u['rows']} rows change")
        print("daily spend totals that change:", len(moved))
        for d in sorted(moved, key=lambda d: -abs(delta[d]))[:8]:
            now = conn.execute("SELECT spend_gbp FROM daily_summary WHERE date = ?", (d,)).fetchone()["spend_gbp"] or 0
            print(f"  {d}: GBP {now:.2f} -> {now + delta[d]:.2f}")
    if not args.apply or not changes:
        print("Dry run: nothing written." if not args.apply else "Nothing to correct.")
        return
    print("snapshot:", backup_db(prefix="pre_revolut_tz"))
    with get_conn() as conn:
        correct(conn, changes)
        conn.commit()
    for d in sorted(days):
        TRANSACTIONS_DOMAIN.upsert_for_date(d)
    with get_conn() as conn:
        print("recalculated days:", len(days), "| unusual-spend rule:", scan(conn))


if __name__ == "__main__":
    main()
