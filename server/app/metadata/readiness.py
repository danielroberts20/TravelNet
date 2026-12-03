"""
metadata/readiness.py
~~~~~~~~~~~~~~~~~~~~~
Readiness signal for the Watchdog (plan item 2.12).

Unlike /metadata/watchdog (a cheap liveness probe the recovery ladder depends on),
readiness answers "is this host actually in good shape?": can the DB take a write,
is the HDD mounted, is there free disk, and what did the host health monitor last
report. It never raises on a bad result and the Watchdog must only ALERT on it,
never power-cycle: nothing here is fixed by cutting power.
"""

import json
import os
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path

from config.general import (
    DATA_BACKUP_DIR, DB_FILE, HOST_REPORT_FILE, HOST_REPORT_STALE_SECONDS, READINESS_MIN_FREE_MB,
)


def read_host_report(path: Path | None = None, now: float | None = None,
                     stale_after: int | None = None) -> dict:
    """Latest host monitor report plus its age. `state` is one of ok/warn/critical
    (from the report) or missing/stale/unreadable when the report cannot be trusted."""
    path = HOST_REPORT_FILE if path is None else path
    now = time.time() if now is None else now
    stale_after = HOST_REPORT_STALE_SECONDS if stale_after is None else stale_after
    try:
        raw = path.read_text()
    except FileNotFoundError:
        return {"state": "missing", "age_seconds": None}
    except OSError as e:
        return {"state": "unreadable", "age_seconds": None, "error": str(e)}
    try:
        report = json.loads(raw)
        generated = datetime.fromisoformat(report["generated_at"]).timestamp()
    except (ValueError, KeyError, TypeError) as e:
        return {"state": "unreadable", "age_seconds": None, "error": f"bad report: {e}"}
    age = max(0, int(now - generated))
    state = "stale" if age > stale_after else report.get("status", "unreadable")
    return {"state": state, "age_seconds": age, "report": report}


def check_db_write(db_file: Path | None = None) -> dict:
    """Take and release the write lock (no data changes). Fails on a locked, read-only
    or corrupt database without touching any rows."""
    db_file = DB_FILE if db_file is None else db_file
    start = time.monotonic()
    try:
        conn = sqlite3.connect(str(db_file), timeout=2)
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute("ROLLBACK")
        finally:
            conn.close()
        return {"ok": True, "ms": round((time.monotonic() - start) * 1000, 1)}
    except Exception as e:
        return {"ok": False, "error": str(e)[:200]}


def check_hdd_mounted(path: Path | None = None) -> dict:
    path = DATA_BACKUP_DIR if path is None else path
    return {"ok": os.path.ismount(path)}


def check_disk_free(path: Path | None = None, min_free_mb: int | None = None) -> dict:
    path = DB_FILE.parent if path is None else path
    min_free_mb = READINESS_MIN_FREE_MB if min_free_mb is None else min_free_mb
    try:
        st = os.statvfs(path)
        free_mb = round(st.f_bavail * st.f_frsize / (1024 * 1024))
        return {"ok": free_mb >= min_free_mb, "free_mb": free_mb}
    except OSError as e:
        return {"ok": False, "error": str(e)[:200]}


def get_readiness() -> dict:
    host = read_host_report()
    db = check_db_write()
    hdd = check_hdd_mounted()
    disk = check_disk_free()

    reasons = []
    if not db["ok"]:
        reasons.append("db_write_failed")
    if not hdd["ok"]:
        reasons.append("hdd_not_mounted")
    if not disk["ok"]:
        reasons.append("disk_low")
    if host["state"] in ("missing", "stale", "unreadable"):
        reasons.append(f"host_report_{host['state']}")
    elif host["state"] == "critical":
        reasons.append("host_report_critical")

    return {
        "ready": not reasons,
        "reasons": reasons,
        # True when the host report says a power cycle cannot help (disk/SMART/mount/WAL).
        "storage_trouble": bool(host.get("report", {}).get("storage_trouble")),
        "db_write": db,
        "hdd_mounted": hdd,
        "disk": disk,
        "host_report": host,
        "generated_at": datetime.now(tz=timezone.utc).isoformat(timespec="seconds"),
    }
