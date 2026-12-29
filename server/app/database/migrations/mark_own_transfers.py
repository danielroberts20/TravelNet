"""
database/migrations/mark_own_transfers.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
One-off: mark outgoing rows stored before OWN_TRANSFER_PATTERNS existed as moves between the owner's own accounts.

Only `is_internal` changes, from 0 to 1. The keys of the changed rows are saved first, so --undo can put them back.
Running it again changes nothing. Incoming rows are listed but only changed with --incoming.

    python -m database.migrations.mark_own_transfers                    # dry run, reads only
    python -m database.migrations.mark_own_transfers --apply            # save the keys, mark, recalculate the days
    python -m database.migrations.mark_own_transfers --undo <file>
"""
import argparse
import json
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from config.general import DATA_DIR
from database.connection import get_conn
from database.transaction.ingest.util import is_own_transfer
from database.transaction.own_transfers import find_pairs
from scheduled_tasks.daily_summary.transactions import TRANSACTIONS_DOMAIN

COLUMNS = "id, source, currency, timestamp, amount, amount_gbp, description"


def plan(conn, incoming: bool = False) -> list[dict]:
    """The rows to mark. Reads only."""
    sign = "amount > 0" if incoming else "amount < 0"
    rows = [dict(r) for r in conn.execute(
        f"SELECT {COLUMNS} FROM transactions WHERE is_internal = 0 AND is_interest = 0 AND {sign} ORDER BY timestamp").fetchall()
        if is_own_transfer(r["description"])]
    if not incoming:
        have = {(r["id"], r["source"], r["currency"]) for r in rows}
        for p in find_pairs(conn):
            if (p["id"], p["source"], p["currency"]) not in have:
                rows.append(dict(conn.execute(f"SELECT {COLUMNS} FROM transactions WHERE id = ? AND source = ? AND currency = ?",
                                              (p["id"], p["source"], p["currency"])).fetchone()))
    return rows


def write(rows: list[dict], value: int) -> list[str]:
    """Set the flag and recalculate the days the rows fall on. Returns those days."""
    with get_conn() as conn:
        conn.executemany("UPDATE transactions SET is_internal = ? WHERE id = ? AND source = ? AND currency = ?",
                         [(value, r["id"], r["source"], r["currency"]) for r in rows])
        conn.commit()
        days = sorted({d[0] for r in rows for d in conn.execute(
            "SELECT date FROM daily_summary WHERE utc_start <= ? AND utc_end > ?", (r["timestamp"], r["timestamp"]))})
    for day in days:
        TRANSACTIONS_DOMAIN.upsert_for_date(day)
    return days


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--incoming", action="store_true", help="mark money arriving from the owner's own accounts instead")
    ap.add_argument("--undo", help="a file saved by --apply: set its rows back to 0")
    args = ap.parse_args(argv)
    if args.undo:
        rows = json.loads(Path(args.undo).read_text())
        print(f"{len(rows)} rows set back; {len(write(rows, 0))} days recalculated")
        return
    with get_conn(read_only=True) as conn:
        rows = plan(conn, args.incoming)
    by_source = Counter(r["source"] for r in rows)
    print(f"{len(rows)} rows, GBP {sum(abs(r['amount_gbp'] or 0) for r in rows):,.2f}: {dict(by_source)}")
    if not args.apply or not rows:
        print("Dry run: nothing written." if not args.apply else "Nothing to change.")
        return
    saved = Path(DATA_DIR) / f"own_transfers_marked_{datetime.now(timezone.utc):%Y-%m-%d_%H-%M-%S}.json"
    saved.write_text(json.dumps([{k: r[k] for k in ("id", "source", "currency", "timestamp")} for r in rows]))
    print(f"saved the keys in {saved}; {len(write(rows, 1))} days recalculated")


if __name__ == "__main__":
    main()
