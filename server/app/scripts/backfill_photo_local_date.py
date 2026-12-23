"""
One-off fill of photo_metadata.local_date, which uploads never set.

The date is the calendar day of taken_at in the timezone the trip was in at that moment, the same as new uploads.
Every row is recomputed, so it is safe to run again (e.g. after a timezone change was recorded late).
Only local_date changes.

  docker exec travelnet python3 -m scripts.backfill_photo_local_date            # dry run: counts the changes
  docker exec travelnet python3 -m scripts.backfill_photo_local_date --apply    # backs up the database first
"""
import sys
from datetime import datetime, timezone

from database.connection import backup_db, get_conn
from database.journal import timing


def plan(conn, transitions) -> list[tuple[int, str]]:
    """[(id, correct local_date)] for rows whose value would change."""
    changes = []
    for row in conn.execute("SELECT id, taken_at, local_date FROM photo_metadata"):
        when = datetime.strptime(row["taken_at"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        day = timing.to_local(transitions, when).date().isoformat()
        if day != row["local_date"]:
            changes.append((row["id"], day))
    return changes


def apply(conn, changes) -> int:
    conn.executemany("UPDATE photo_metadata SET local_date = ? WHERE id = ?", [(day, i) for i, day in changes])
    conn.commit()
    return len(changes)


def main(argv=None) -> int:
    do_apply = "--apply" in (argv if argv is not None else sys.argv[1:])
    with get_conn() as conn:
        transitions = timing.load_transitions(conn)
        if not transitions:
            print("No timezone transitions found: refusing to date every photo in UTC")
            return 1
        changes = plan(conn, transitions)
        if not do_apply:
            print(f"{len(changes)} row(s) would change")
        elif changes:
            print("Backup:", backup_db(prefix="pre_photo_local_date"))
            print(f"Updated {apply(conn, changes)} row(s)")
        else:
            print("Nothing to change")
    return 0


if __name__ == "__main__":
    sys.exit(main())
