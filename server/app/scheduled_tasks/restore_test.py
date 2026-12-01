"""
Monthly restore test.
Scheduled: 04:00 on the 5th (the offsite backups run on the 2nd, 9th, 16th and 23rd).

A backup is only worth anything if it can be restored. This flow does a full dry run of the disaster-recovery
path against the NEWEST offsite backup, entirely in a temporary folder (the live database is only read):

  list R2 -> newest .db.zst.age -> must be recent -> download -> age decrypt -> zstd decompress
  -> PRAGMA integrity_check -> row counts compared with the live database

Any failure raises, which sends the usual failure notification. Nothing is restored or changed.
"""
import re
import shutil
import sqlite3
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

from prefect import flow, get_run_logger

from config.general import DATA_DIR, DB_FILE
from config.settings import settings
from database.restore import MIN_ROWS_FOR_WARNING, SHRINK_WARN_RATIO, row_counts
from notifications import log_on_success, notify_on_completion, record_flow_result
from scheduled_tasks.cloudflare_db_backup import _require_key_file, _run

MIN_TABLE_COVERAGE = 0.8     # the backup must hold at least this share of the live tables
MAX_BACKUP_AGE_DAYS = 10     # backups run at least every 7 days; more than this means they have stopped
FREE_SPACE_FACTOR = 6        # temp space needed, as a multiple of the encrypted object's size
NICE = ["nice", "-n", "19"]  # production Pi: keep the decrypt/decompress/check from competing with ingest

_DATE = re.compile(r"(\d{4}-\d{2}-\d{2})")


def pick_newest(listing: str) -> tuple[str, int, datetime]:
    """From `rclone ls` output return (path, size_bytes, backup_date) of the newest .db.zst.age object."""
    best = None
    for line in listing.splitlines():
        parts = line.strip().split(None, 1)
        if len(parts) != 2 or not parts[1].strip().endswith(".db.zst.age"):
            continue
        size, name = int(parts[0]), parts[1].strip()
        m = _DATE.search(Path(name).name)
        if not m:
            continue
        day = datetime.strptime(m.group(1), "%Y-%m-%d").replace(tzinfo=timezone.utc)
        key = (day, name)
        if best is None or key > best[0]:
            best = (key, name, size, day)
    if best is None:
        raise RuntimeError("No .db.zst.age backup found in R2")
    return best[1], best[2], best[3]


def check_age(day: datetime, now: datetime | None = None, max_days: int = MAX_BACKUP_AGE_DAYS) -> int:
    """Return the backup's age in days; raise if the newest backup is too old (backups have stopped)."""
    age = ((now or datetime.now(timezone.utc)) - day).days
    if age > max_days:
        raise RuntimeError(f"Newest R2 backup is {age} days old (limit {max_days}); backups may have stopped")
    return age


def check_counts(backup: dict[str, int], live: dict[str, int]) -> list[str]:
    """Compare a restored backup with the live database; return the tables that only exist live.

    A table missing from the backup is normal when it was created after the backup was taken (the backup is
    up to a week old), so it is reported, not failed. What fails: a backup holding too few of the live tables,
    or a table that has shrunk badly. Row counts in live are always >= the backup's for an append-only table.
    """
    newer = sorted(t for t in live if t not in backup)
    covered = len(live) - len(newer)
    if live and covered / len(live) < MIN_TABLE_COVERAGE:
        raise RuntimeError(f"Restored backup looks incomplete: it has only {covered} of the {len(live)} live tables")
    shrunk = [
        f"{t}: backup has {backup[t]:,} rows, live has {live[t]:,}"
        for t in sorted(backup)
        if t in live and live[t] >= MIN_ROWS_FOR_WARNING and backup[t] < live[t] * SHRINK_WARN_RATIO
    ]
    if shrunk:
        raise RuntimeError("Restored backup looks incomplete: " + "; ".join(shrunk[:5]))
    return newer


def full_check(db_path: Path) -> None:
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        rows = [r[0] for r in conn.execute("PRAGMA integrity_check;").fetchall()]
    except sqlite3.DatabaseError as e:
        raise RuntimeError(f"integrity_check could not read the restored database: {type(e).__name__}") from e
    finally:
        conn.close()
    if rows != ["ok"]:
        raise RuntimeError(f"integrity_check failed on the restored backup: {'; '.join(rows[:3])}")


def run_restore_test(work: Path, key_path: str, live_db: Path) -> dict:
    """The whole check, with the work folder and live database passed in so it can be tested."""
    log = get_run_logger()
    _require_key_file(key_path)

    listing = _run(["rclone", "ls", f"{settings.rclone_remote}:{settings.rclone_bucket}"], timeout=60).stdout
    name, size, day = pick_newest(listing)
    age_days = check_age(day)
    log.info("Newest backup: %s (%.1f MB, %d days old)", name, size / 1_048_576, age_days)

    free = shutil.disk_usage(work).free
    if free < size * FREE_SPACE_FACTOR:
        raise RuntimeError(f"Not enough free space for a restore test ({free // 1_048_576} MB free)")

    local = work / Path(name).name
    _run(["rclone", "copy", f"{settings.rclone_remote}:{settings.rclone_bucket}/{name}", str(work)], timeout=900)
    if not local.is_file() or local.stat().st_size != size:
        raise RuntimeError("Downloaded backup is missing or its size differs from R2")

    compressed = local.with_suffix("")                    # X.db.zst
    _run(NICE + ["age", "--decrypt", "-i", key_path, "-o", str(compressed), str(local)], timeout=600)
    local.unlink()
    restored = compressed.with_suffix("")                 # X.db
    _run(NICE + ["zstd", "--decompress", str(compressed), "-o", str(restored)], timeout=900)
    compressed.unlink()

    t0 = time.monotonic()
    full_check(restored)
    log.info("integrity_check ok (%.0fs)", time.monotonic() - t0)

    backup_counts = row_counts(restored)
    live_counts = row_counts(live_db)
    newer_tables = check_counts(backup_counts, live_counts)

    return {
        "backup": name,
        "backup_age_days": age_days,
        "encrypted_mb": round(size / 1_048_576, 1),
        "tables": len(backup_counts),
        "rows": sum(backup_counts.values()),
        "tables_added_since_backup": newer_tables,
    }


@flow(name="Restore Test", on_failure=[notify_on_completion], on_crashed=[notify_on_completion], on_completion=[log_on_success])
def restore_test_flow():
    with tempfile.TemporaryDirectory(dir=DATA_DIR) as tmp:
        result = run_restore_test(Path(tmp), settings.age_key_path, Path(DB_FILE))
    record_flow_result(result)
    return result


if __name__ == "__main__":
    restore_test_flow()
