"""
Staging and requesting a database restore (the API half; the swap itself is scripts/restore_db_host.sh).

The API never replaces the live database. It downloads, decrypts and verifies a backup, saves it as
``<data>/restore/staged.db`` (on the same filesystem as travel.db, so the host can rename it into place),
lets you compare it with the live database, and — after an explicit confirmation — writes a request file.
A host-side systemd unit watches for that file and does the stop / snapshot / swap / restart / rollback.

Files in the restore directory:
    staged.db        the verified backup waiting to be restored
    staged.json      what it is: backup name, sha256, when it was staged
    request.txt      written on confirmation: ``sha256=<hex>`` and ``requested_at=<epoch>`` (plain lines, so the
                     root-run script can parse it with strict patterns)
    status.json      written by the host script: running | ok | rolled_back | failed | rejected
    pre_restore_*/   the previous database, kept whole by every restore (the undo)
"""
import hashlib
import json
import os
import sqlite3
import time
from pathlib import Path
from typing import Optional

from config.general import DATA_DIR

RESTORE_DIR = DATA_DIR / "restore"
STAGED_MAX_AGE_S = 3600          # a staged backup older than this must be staged again
SHRINK_WARN_RATIO = 0.5          # warn when a table in the backup has under half the live rows
MIN_ROWS_FOR_WARNING = 100


class RestoreError(Exception):
    """A restore step was refused; the message is safe to show to the user."""


def staged_path(d: Optional[Path] = None) -> Path:
    d = d or RESTORE_DIR
    return d / "staged.db"


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def row_counts(db_path: Path) -> dict[str, int]:
    """Row count per table, opened read-only (never creates -wal/-shm next to a database it only inspects)."""
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        names = [r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
        return {n: conn.execute(f"SELECT COUNT(*) FROM [{n}]").fetchone()[0] for n in names}
    finally:
        conn.close()


def compare_counts(staged: dict[str, int], live: dict[str, int]) -> tuple[list[dict], list[str]]:
    """Side-by-side rows plus plain-language warnings for anything that looks like going backwards."""
    rows, warnings = [], []
    for table in sorted(set(staged) | set(live)):
        s, l = staged.get(table), live.get(table)
        rows.append({"table": table, "staged": s, "live": l, "delta": None if s is None or l is None else s - l})
        if s is None and (l or 0) > 0:
            warnings.append(f"{table} is not in the backup (live has {l:,} rows)")
        elif l is not None and l >= MIN_ROWS_FOR_WARNING and s is not None and s < l * SHRINK_WARN_RATIO:
            warnings.append(f"{table}: backup has {s:,} rows, live has {l:,}")
    return rows, warnings


def save_meta(meta: dict, d: Optional[Path] = None) -> None:
    d = d or RESTORE_DIR
    tmp = d / "staged.json.tmp"
    tmp.write_text(json.dumps(meta))
    os.replace(tmp, d / "staged.json")


def load_meta(d: Optional[Path] = None) -> Optional[dict]:
    d = d or RESTORE_DIR
    try:
        return json.loads((d / "staged.json").read_text())
    except (OSError, ValueError):
        return None


def request_pending(d: Optional[Path] = None) -> bool:
    d = d or RESTORE_DIR
    return (d / "request.txt").exists()


def read_status(d: Optional[Path] = None) -> Optional[dict]:
    d = d or RESTORE_DIR
    try:
        return json.loads((d / "status.json").read_text())
    except (OSError, ValueError):
        return None


def discard_staged(d: Optional[Path] = None) -> None:
    d = d or RESTORE_DIR
    if request_pending(d):
        raise RestoreError("A restore is already requested and cannot be discarded now")
    for name in ("staged.db", "staged.json"):
        try:
            (d / name).unlink()
        except FileNotFoundError:
            pass


def request_restore(d: Optional[Path] = None, now: Optional[float] = None) -> dict:
    """Validate the staged backup and write the request that the host script acts on. Raises RestoreError."""
    d = d or RESTORE_DIR
    now = time.time() if now is None else now
    staged, meta = staged_path(d), load_meta(d)
    if request_pending(d):
        raise RestoreError("A restore is already requested")
    if not meta or not staged.is_file() or staged.is_symlink():
        raise RestoreError("Nothing is staged; stage a backup first")
    if now - float(meta.get("staged_at", 0)) > STAGED_MAX_AGE_S:
        raise RestoreError("The staged backup is more than an hour old; stage it again")
    digest = sha256_file(staged)
    if digest != meta.get("sha256"):
        raise RestoreError("The staged file does not match what was staged; stage it again")
    tmp = d / "request.tmp"
    tmp.write_text(f"sha256={digest}\nrequested_at={int(now)}\n")
    # status.json from an earlier restore would be misread as this one's result
    try:
        (d / "status.json").unlink()
    except FileNotFoundError:
        pass
    os.replace(tmp, d / "request.txt")
    return {"sha256": digest, "backup": meta.get("filename")}
