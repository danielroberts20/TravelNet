"""
upload/shortcut/router.py
~~~~~~~~~~~~~~~~~~~~~~~~~
POST /upload/shortcut — store a new version of an iOS Shortcut (`.shortcut`) or a Scriptable script (`.js`).

Sent by the "Upload Shortcut File" Shortcut as a form: `file` (the exported file) and `archive` (1 or 0). The file is
decoded, compared with the latest stored version by content (not by bytes: every export is re-signed), and stored as
v<N> only if it changed. See automation/store.py for identity and layout, and docs plans/SHORTCUT_DOCS.md.
"""
import logging

from fastapi import APIRouter, Depends, File, Form, HTTPException, UploadFile  # type: ignore

from auth import require_upload_token
from automation import shortcut_file
from automation import store
from automation.store import AutomationStoreError, parse_archive_flag, save_upload

router = APIRouter()
logger = logging.getLogger(__name__)


@router.post("", dependencies=[Depends(require_upload_token)])
def upload_shortcut(
    file: UploadFile = File(..., description="An exported .shortcut file, or a Scriptable .js script"),
    archive: str | None = Form(None, description="1 to mark it archived, 0 to bring it back; absent keeps the state"),
):
    """Decode and store the file as the latest version if its content changed.

    A plain `def` so FastAPI runs the decode (pure Python) in its thread pool, off the event loop.
    Returns `status`: `created` (v1), `new_version`, `unchanged`, or `archive_changed`.
    """
    data = file.file.read(shortcut_file.MAX_INPUT_BYTES + 1)
    if len(data) > shortcut_file.MAX_INPUT_BYTES:
        raise HTTPException(status_code=413, detail="File is larger than the upload limit")
    try:
        result = save_upload(data, file.filename or "", parse_archive_flag(archive), backup=store.BACKUP_DIR)
    except AutomationStoreError as e:
        logger.warning("Automation upload refused (%s): %s", file.filename, e)
        raise HTTPException(status_code=400, detail=str(e))
    logger.info("Automation upload: %s %s -> v%d (%s%s)", result["kind"], result["name"], result["version"],
                result["status"], ", archived" if result["archived"] else "")
    return result
