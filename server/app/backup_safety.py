"""
backup_safety.py
~~~~~~~~~~~~~~~~
Two cheap checks shared by the photo store and the backup flows.

* require_sentinel(): the external drive is bind-mounted into the containers, and a bind mount looks
  "mounted" even when the drive is missing (Docker just creates empty folders on the SD card). A small marker
  file that only exists on the real drive tells the two apart.
* quick_check(): PRAGMA quick_check on a database snapshot, so a damaged backup is found the day it is made.
"""
import sqlite3
from pathlib import Path

SENTINEL_NAME = ".hdd_sentinel"


class StorageUnavailable(Exception):
    """The external drive is not behind this folder, so writing would silently fill the system disk."""


def require_sentinel(folder: Path | str) -> Path:
    """Raise StorageUnavailable unless `folder` holds the drive's marker file. Returns the folder."""
    folder = Path(folder)
    if not (folder / SENTINEL_NAME).is_file():
        raise StorageUnavailable(
            f"{folder} has no {SENTINEL_NAME}: the external drive looks unmounted, "
            "refusing to write to the system disk"
        )
    return folder


def quick_check(db_path: Path | str) -> None:
    """Raise RuntimeError unless SQLite's quick_check reports ok for the file at `db_path`."""
    conn = sqlite3.connect(f"file:{Path(db_path)}?mode=ro", uri=True)
    try:
        rows = [r[0] for r in conn.execute("PRAGMA quick_check;").fetchall()]
    except sqlite3.DatabaseError as e:
        raise RuntimeError(f"Backup quick_check could not read the snapshot: {type(e).__name__}") from e
    finally:
        conn.close()
    if rows != ["ok"]:
        raise RuntimeError(f"Backup quick_check failed: {'; '.join(rows[:3])}")
