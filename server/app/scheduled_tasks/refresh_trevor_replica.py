"""
Daily refresh of the read replica that Trevor's BACKGROUND jobs read. Scheduled: 06:50 UTC daily.

Why a replica: briefs, explanations and audits may run heavy queries; they must not slow or lock the live database,
and they are allowed to be a few hours behind. Interactive chat keeps reading the live database, so "what did I spend
today" stays current. The copy is made with SQLite's online backup (consistent while TravelNet writes), checked,
switched to rollback-journal mode (so a read-only reader needs no -wal or -shm files), and moved into place atomically.
It holds exactly what travel.db holds: Trevor's table allow-list applies to it unchanged.
"""
import logging
import os
import sqlite3
from pathlib import Path

from prefect import flow

from config.general import DATA_DIR, DB_FILE
from notifications import log_on_success, notify_on_completion
from scheduled_tasks.job_logging import logger_or_fallback

logger = logging.getLogger(__name__)

REPLICA_DIR = DATA_DIR / "replica"
REPLICA_FILE = REPLICA_DIR / "travel_replica.db"


def refresh_replica(source: Path = None, target: Path = None) -> dict:
    """Copy source to target atomically. Raises (leaving the old replica untouched) if the copy fails its check."""
    source = Path(source or DB_FILE)
    target = Path(target or REPLICA_FILE)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(target.name + ".tmp")
    for p in (tmp, tmp.with_name(tmp.name + "-wal"), tmp.with_name(tmp.name + "-shm")):
        p.unlink(missing_ok=True)
    src = sqlite3.connect(f"file:{source}?mode=ro", uri=True, timeout=30)
    dst = sqlite3.connect(tmp)
    try:
        src.backup(dst)
        dst.execute("PRAGMA journal_mode=DELETE")
        ok = dst.execute("PRAGMA quick_check").fetchone()[0]
        if ok != "ok":
            raise RuntimeError(f"replica failed its integrity check: {ok}")
        tables = dst.execute("SELECT COUNT(*) FROM sqlite_master WHERE type='table'").fetchone()[0]
    finally:
        dst.close()
        src.close()
    os.replace(tmp, target)
    size_mb = round(target.stat().st_size / (1024 * 1024), 1)
    return {"path": str(target), "size_mb": size_mb, "tables": tables}


@flow(name="refresh-trevor-replica", on_failure=[notify_on_completion], on_crashed=[notify_on_completion],
      on_completion=[log_on_success], retries=1, retry_delay_seconds=120)
def refresh_trevor_replica_flow():
    result = refresh_replica()
    logger_or_fallback(__import__("prefect").get_run_logger, __name__).info(
        "replica refreshed: %s MB, %s tables", result["size_mb"], result["tables"])
    return result


if __name__ == "__main__":
    refresh_trevor_replica_flow()
