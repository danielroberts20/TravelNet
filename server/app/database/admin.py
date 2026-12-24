import logging
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import time
from typing import Generator, Optional

from fastapi import APIRouter, BackgroundTasks, HTTPException, Depends, Query
from fastapi.responses import FileResponse, StreamingResponse
from pydantic import BaseModel

from config.general import DB_FILE
from auth import require_admin_token, require_upload_token
from database import restore
from database.connection import backup_db, get_conn
from database.pruning import (
    CASCADE_ONLY, DEFAULT_TABLES, TABLE_CONFIG,
    _CASCADE_PARENTS,
    default_prune_tables, get_prune_counts, prunable_tables, prune_before, validate_cutoff, validate_tables,
)
from config.settings import settings


router = APIRouter()
logger = logging.getLogger(__name__)

# Tables excluded from the Dashboard reset endpoint (full table wipe).
# Separate from EXCLUDE_TABLES in pruning.py — that controls timestamp-based
# pruning; this controls whether a table can be fully cleared in one operation.
RESET_EXCLUDE: set[str] = {
    "places",            # geographic reference grid; everything FKs into this
    "fx_rates",          # needed for backfill_gbp on surviving transactions
    "api_usage",         # monthly counter; wiping mid-month breaks quota tracking
    "cost_of_living",    # manually curated reference data; no re-ingestion path
    "flights",           # manually logged; no automated re-ingestion path
    "known_places",      # spatial memory built over weeks; not casually resettable
    "place_visits",      # visits linked to known_places; same reasoning
    "transition_timezone",     # structural; re-seeded by dedicated flow only
    "country_transitions",     # structural; re-seeded by dedicated flow only
    "ml_day_embeddings",       # expensive to regenerate; cleared by model rerun only
    "ml_destination_profiles",
    "ml_causal_graph",
    "ml_labels",               # the owner's answers; no way to re-create them
}

RESETTABLE_TABLES: list[str] = sorted(
    set(TABLE_CONFIG.keys()) - RESET_EXCLUDE
)


class PruneRequest(BaseModel):
    cutoff: str
    tables: Optional[list[str]] = None

@router.get("/resettable-tables", dependencies=[Depends(require_upload_token)])
async def get_resettable_tables():
    """Return the tables eligible for resetting."""
    return {"tables": RESETTABLE_TABLES}

@router.get("/prune/tables", dependencies=[Depends(require_upload_token)])
async def prune_tables_list():
    """Return the tables eligible for pruning and their cascade relationships."""
    return {
        "tables":          prunable_tables(),
        "cascade_only":    list(CASCADE_ONLY),
        "pre_delete":      [],
        "cascade_parents": _CASCADE_PARENTS,
        "default":         default_prune_tables(),
    }


@router.post("/prune/preview", dependencies=[Depends(require_upload_token)])
def prune_preview(req: PruneRequest):
    """Return row counts that would be deleted — no data is modified."""
    try:
        validate_tables(req.tables or default_prune_tables())
        validate_cutoff(req.cutoff, req.tables)
        with get_conn(read_only=True) as conn:
            counts = get_prune_counts(conn, req.cutoff, req.tables)
        return {"counts": counts}
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception:
        logger.exception("Prune preview failed")
        raise HTTPException(status_code=500, detail="Prune preview failed")


@router.post("/prune/execute", dependencies=[Depends(require_admin_token)])
def prune_execute(req: PruneRequest):
    """Create a pre-prune backup then delete rows older than cutoff.

    Needs the admin token. The cutoff may not be in the future, and trip data may only be pruned from before the
    trip started (log tables are exempt). Protected tables (photos, places, transitions) are refused.
    """
    try:
        validate_tables(req.tables or default_prune_tables())
        validate_cutoff(req.cutoff, req.tables)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

    try:
        backup_path = backup_db(prefix="pre_prune")
        with get_conn() as conn:
            deleted = prune_before(conn, req.cutoff, req.tables)
        logger.warning(
            f"Prune executed: cutoff={req.cutoff}, tables={req.tables}, "
            f"deleted={deleted}, backup={backup_path}"
        )
        return {"deleted": deleted, "backup": str(backup_path)}
    except Exception:
        logger.exception("Prune failed")
        raise HTTPException(status_code=500, detail="Prune failed; see the server log")


@router.get("/download", dependencies=[Depends(require_upload_token)])
def download(background_tasks: BackgroundTasks):
    """Create a point-in-time DB backup and stream it to the caller.

    The backup file is scheduled for deletion once the response is sent so it
    does not accumulate on disk.
    """
    backup_path = backup_db()
    background_tasks.add_task(os.remove, backup_path)
    logger.info(f"Database backup created at {backup_path}, scheduled for deletion after response")
    return FileResponse(
        path=backup_path,
        filename=backup_path.name,
        media_type="application/octet-stream",
    )


# Disposable tables: reset without a pre-reset backup, and without a WARNING line (see reset_table).
NO_BACKUP_RESET_TABLES = {"log_digest"}


@router.post("/reset", dependencies=[Depends(require_admin_token)])
def reset_table(table: str, confirm: str = ""):
    """Delete all rows from one resettable table, after taking a backup.

    Needs the admin token (not the upload token that every Shortcut carries), is POST-only, and `confirm` must
    repeat the table name. A backup is taken first; if it fails nothing is deleted.
    Only tables listed in RESETTABLE_TABLES are permitted (HTTP 400 otherwise).
    """
    if table not in RESETTABLE_TABLES:
        raise HTTPException(status_code=400, detail=f"Table '{table}' is not resettable")
    if confirm != table:
        raise HTTPException(status_code=400, detail="confirm must repeat the table name")
    backup_path = None
    if table not in NO_BACKUP_RESET_TABLES:
        try:
            backup_path = backup_db(prefix="pre_reset")
        except Exception:
            logger.exception("Reset of %s refused: the pre-reset backup failed", table)
            raise HTTPException(status_code=500, detail="Backup failed; nothing was deleted")
    try:
        with get_conn() as conn:
            conn.execute(f"DELETE FROM [{table}]")
            conn.commit()
    except Exception:
        logger.exception("Reset of %s failed", table)
        raise HTTPException(status_code=500, detail="Could not clear the table")
    if table in NO_BACKUP_RESET_TABLES:
        # INFO, not WARNING: the digest handler stores WARNING+ in log_digest, which would put this line straight back
        logger.info("Table %s was cleared (no backup taken)", table)
    else:
        logger.warning("Table %s was cleared (backup: %s)", table, backup_path)
    return {"message": f"Table '{table}' cleared successfully", "backup": str(backup_path)}


# ------------------------------------------------
# Restore from Cloudflare R2
# ------------------------------------------------

def _sse(message: str, level: str = "info") -> str:
    return f"data: {level}|{message}\n\n"


@router.get("/restore/list", dependencies=[Depends(require_upload_token)])
def list_r2_backups():
    """List .db.age and .db.zst.age backups available in Cloudflare R2."""
    try:
        result = subprocess.run(
            ["rclone", "ls", f"{settings.rclone_remote}:{settings.rclone_bucket}"],
            capture_output=True, text=True, timeout=30
        )
        if result.returncode != 0:
            return {"error": result.stderr.strip(), "backups": []}

        backups = []
        for line in result.stdout.splitlines():
            parts = line.strip().split(None, 1)
            if len(parts) == 2 and parts[1].endswith(".age"):
                size_bytes, filename = parts
                backups.append({
                    "filename": filename.strip(),
                    "size_bytes": int(size_bytes),
                })

        return {
            "backups": sorted(backups, key=lambda x: x["filename"], reverse=True)
        }

    except FileNotFoundError:
        return {"error": "rclone not found in container", "backups": []}
    except subprocess.TimeoutExpired:
        return {"error": "rclone timed out listing R2", "backups": []}


def _restore_stream(filename: str, stage: bool) -> Generator[str, None, None]:
    with tempfile.TemporaryDirectory(dir="/data") as tmp:
        tmp_path = Path(tmp)
        
        remote_path = Path(filename)          # can be "dir/name.db.age"
        local_name = remote_path.name         # always "name.db.age"

        encrypted = tmp_path / local_name
        after_decrypt = tmp_path / Path(local_name).with_suffix("")   # strips .age
        is_compressed = after_decrypt.suffix == ".zst"
        db_path = after_decrypt.with_suffix("") if is_compressed else after_decrypt

        # Step 1: Download
        yield _sse(f"── Step 1: Downloading {filename} from R2…")
        r = subprocess.run(
            ["rclone", "copy",
             f"{settings.rclone_remote}:{settings.rclone_bucket}/{filename}",
             str(tmp_path)],
            capture_output=True, text=True, timeout=120
        )
        if r.returncode != 0:
            yield _sse(f"✗ Download failed: {r.stderr.strip()}", "error")
            return
        yield _sse("    ✓ Downloaded")

        # Step 2: Decrypt
        yield _sse("── Step 2: Decrypting…")
        r = subprocess.run(
            ["age", "--decrypt", "-i", settings.age_key_path,
             "-o", str(after_decrypt), str(encrypted)],
            capture_output=True, text=True, timeout=600
        )
        if r.returncode != 0:
            yield _sse(f"✗ Decryption failed: {r.stderr.strip()}", "error")
            return
        yield _sse("    ✓ Decrypted")

        # Step 3: Decompress
        yield _sse("── Step 3: Decompressing…")
        if is_compressed:
            r = subprocess.run(
                ["zstd", "--decompress", str(after_decrypt), "-o", str(db_path)],
                capture_output=True, text=True, timeout=120
            )
            if r.returncode != 0:
                yield _sse(f"✗ Decompression failed: {r.stderr.strip()}", "error")
                return
            yield _sse("    ✓ Decompressed")
        else:
            yield _sse("    ↷ Skipped (not a .zst file)")

        # Step 4: Integrity check
        yield _sse("── Step 4: Integrity check…")
        try:
            conn = sqlite3.connect(str(db_path))
            row = conn.execute("PRAGMA integrity_check;").fetchone()
            conn.close()
            if row[0] != "ok":
                yield _sse(f"✗ Integrity check FAILED: {row[0]}", "error")
                return
            yield _sse("    ✓ Integrity check passed")
        except Exception as e:
            yield _sse(f"✗ Integrity check error: {e}", "error")
            return

        # Step 5: Row counts
        yield _sse("── Step 5: Row counts…")
        try:
            conn = sqlite3.connect(str(db_path))
            tables = [r[0] for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name;"
            ).fetchall()]
            for table in tables:
                count = conn.execute(
                    f"SELECT COUNT(*) FROM [{table}];"
                ).fetchone()[0]
                yield _sse(f"    {table:<35} {count:>8,} rows")
            conn.close()
        except Exception as e:
            yield _sse(f"✗ Row count error: {e}", "error")
            return

        yield _sse("── Backup looks healthy.")
        yield _sse("")

        if not stage:
            yield _sse(
                "ℹ  Dry run complete. No changes made to the live database.",
                "success"
            )
            return

        # Step 6: stage. The API never replaces the live database; the host script does, with every service stopped.
        yield _sse("── Step 6: Staging for restore…")
        try:
            if restore.request_pending():
                yield _sse("✗ A restore is already requested", "error")
                return
            restore.RESTORE_DIR.mkdir(parents=True, exist_ok=True)
            restore.discard_staged()
            os.replace(db_path, restore.staged_path())      # same filesystem as travel.db: the host renames it in
            digest = restore.sha256_file(restore.staged_path())
            restore.save_meta({"filename": filename, "sha256": digest, "staged_at": time.time()})
        except Exception as e:
            logger.exception("Staging the restore failed")
            yield _sse(f"✗ Could not stage the backup: {type(e).__name__}", "error")
            return
        yield _sse("    ✓ Staged. Compare it with the live database, then confirm to restore.", "success")


@router.get("/restore/stream", dependencies=[Depends(require_upload_token)])
def stream_restore(filename: str = Query(...), live: bool = Query(False)):
    """SSE stream for a restore DRY RUN (download, decrypt, decompress, integrity check, row counts).

    Never changes the database. `live=true` is no longer accepted here: use POST /restore/stage (admin token).
    """
    if live:
        raise HTTPException(status_code=400, detail="Live restore moved: stage with the admin token, then request it")
    return StreamingResponse(
        _restore_stream(filename, False),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@router.post("/restore/stage", dependencies=[Depends(require_admin_token)])
def stage_restore(filename: str = Query(...)):
    """SSE stream: the dry run, then save the verified backup as the staged restore (nothing is replaced)."""
    return StreamingResponse(
        _restore_stream(filename, True),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@router.get("/restore/staged", dependencies=[Depends(require_admin_token)])
def staged_restore():
    """The staged backup compared with the live database, and any warnings (backup much smaller, tables missing)."""
    meta = restore.load_meta()
    if not meta or not restore.staged_path().is_file():
        return {"staged": None, "pending": restore.request_pending(), "status": restore.read_status()}
    try:
        rows, warnings = restore.compare_counts(
            restore.row_counts(restore.staged_path()), restore.row_counts(Path(DB_FILE)))
    except Exception:
        logger.exception("Could not compare the staged backup")
        raise HTTPException(status_code=500, detail="Could not compare the staged backup")
    return {
        "staged": {"filename": meta.get("filename"), "staged_at": meta.get("staged_at"),
                   "expires_in_s": max(0, int(restore.STAGED_MAX_AGE_S - (time.time() - float(meta.get("staged_at", 0)))))},
        "comparison": rows, "warnings": warnings,
        "pending": restore.request_pending(), "status": restore.read_status(),
    }


class RestoreRequest(BaseModel):
    confirm: str


@router.post("/restore/request", dependencies=[Depends(require_admin_token)])
def request_restore_route(req: RestoreRequest):
    """Ask the host to swap the staged backup in. The typed confirmation must be RESTORE."""
    if req.confirm != "RESTORE":
        raise HTTPException(status_code=400, detail="confirm must be RESTORE")
    try:
        result = restore.request_restore()
    except restore.RestoreError as e:
        raise HTTPException(status_code=400, detail=str(e))
    logger.warning("Database restore requested from %s", result["backup"])
    return {"status": "requested", "backup": result["backup"]}


@router.delete("/restore/staged", dependencies=[Depends(require_admin_token)])
def discard_staged_route():
    try:
        restore.discard_staged()
    except restore.RestoreError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return {"status": "discarded"}


@router.get("/restore/status", dependencies=[Depends(require_upload_token)])
def restore_status():
    """The outcome of the last host-side restore (state: running | ok | rolled_back | failed | rejected), if any."""
    return {"pending": restore.request_pending(), "status": restore.read_status()}
