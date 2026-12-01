"""
One-off repair for TN-008: photos whose EXIF time had no offset were stored as if it were UTC.

Recomputes taken_at for exactly those rows with the fixed _parse_taken_at() and, with --apply, updates them.
Only taken_at changes: stored files keep their paths, and place/GPS come from the photo's own EXIF coordinates.

  docker exec travelnet python3 -m scripts.backfill_photo_times            # dry run: lists every change
  docker exec travelnet python3 -m scripts.backfill_photo_times --apply    # backs up the database first
"""
import json
import sys

from database.connection import backup_db, get_conn
from upload.photos.router import PhotoItem, _parse_taken_at


def _naive_exif(raw) -> bool:
    if not raw:
        return False
    try:
        exif = json.loads(raw) if isinstance(raw, str) else raw
    except ValueError:
        return False
    return bool(exif.get("DateTimeOriginal") or exif.get("DateTimeDigitized")) and not (
        exif.get("OffsetTimeOriginal") or exif.get("OffsetTime"))


def plan(conn) -> list[tuple[int, str, str]]:
    """[(id, stored taken_at, corrected taken_at)] for rows whose value would change."""
    changes = []
    for row in conn.execute("SELECT id, taken_at, date_created, raw_exif FROM photo_metadata WHERE raw_exif IS NOT NULL"):
        if not _naive_exif(row["raw_exif"]):
            continue
        exif = json.loads(row["raw_exif"]) if isinstance(row["raw_exif"], str) else row["raw_exif"]
        new = _parse_taken_at(PhotoItem(file_path="x", date_created=row["date_created"], exif=exif))
        if new and new != row["taken_at"]:
            changes.append((row["id"], row["taken_at"], new))
    return changes


def apply(conn, changes) -> int:
    conn.executemany("UPDATE photo_metadata SET taken_at = ? WHERE id = ?", [(new, i) for i, _, new in changes])
    conn.commit()
    return len(changes)


def main(argv=None) -> int:
    do_apply = "--apply" in (argv if argv is not None else sys.argv[1:])
    with get_conn() as conn:
        changes = plan(conn)
        for i, old, new in changes:
            print(f"photo {i}: {old} -> {new}")
        print(f"{len(changes)} row(s) would change" if not do_apply else "")
        if do_apply and changes:
            print("Backup:", backup_db(prefix="pre_photo_times"))
            print(f"Updated {apply(conn, changes)} row(s)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
