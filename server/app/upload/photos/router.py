import logging
from base64 import b64decode
from datetime import datetime, timedelta, timezone

from auth import require_phone_token, require_upload_token
from pydantic import BaseModel, Field
from fastapi import APIRouter, Depends, BackgroundTasks, File, Form, HTTPException, Query, Request, UploadFile
from pydantic import ValidationError, field_validator
import hashlib
import json
import time
from typing import Optional
import config.general as cfg
from database.connection import get_conn
from database.periods.accessor import get_current_period
from database.photos.files import PhotoFileRecord, insert_file
from ml.photos.trevor_sync import reconcile_after_change
from database.photos.table import table as photos_table, PhotoMetadataRecord
from upload.photos import storage
from upload.photos.imaging import UnsupportedImage, process_image
from database.location.geocoding import get_place_id

router = APIRouter()
logger = logging.getLogger(__name__)


class PhotoItem(BaseModel):
    filename: str | None = None
    file_extension: str | None = None
    file_path: str | None = None
    file_size_bytes: int | None = None
    date_created: str | None = None
    taken_at: str | None = None
    width: int | None = None
    height: int | None = None
    location_lat: float | None = None
    location_lon: float | None = None
    media_type: str | None = None
    photo_type: str | None = None
    is_screenshot: bool = False
    is_screen_recording: bool = False
    is_favourite: bool = False
    duration_s: float | None = None
    camera_make: str | None = None
    camera_model: str | None = None
    album: str | None = None
    exif: dict | None = None

    @field_validator("file_size_bytes", "width", "height", "location_lat", "location_lon", "duration_s",
                     mode="before")
    @classmethod
    def _blank_number_is_missing(cls, v):
        # Shortcuts sends "" (or "0" for GPS) for a property a photo does not have.
        return None if isinstance(v, str) and not v.strip() else v

    @field_validator("is_screenshot", "is_screen_recording", "is_favourite", mode="before")
    @classmethod
    def _blank_flag_is_false(cls, v):
        if isinstance(v, str):
            return v.strip().lower() in ("true", "yes", "1")
        return v


class PhotosPayload(BaseModel):
    photos: list[PhotoItem]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _date_created_offset(ts: str | None):
    """The UTC offset carried by Shortcuts' date_created ('2026-04-13T12:42:26-04:00'), or None if it has none."""
    from datetime import datetime
    if not ts:
        return None
    try:
        return datetime.fromisoformat(ts.strip().replace("Z", "+00:00")).tzinfo
    except ValueError:
        return None


def _parse_taken_at(item: PhotoItem) -> str | None:
    """Resolve best available timestamp, normalised to ISO 8601 UTC Z suffix.

    Priority:
      1. EXIF DateTimeOriginal/DateTimeDigitized + OffsetTimeOriginal (most accurate). With no EXIF offset the
         wall-clock time takes the offset of date_created, else the trip timezone at that moment
      2. date_created from Shortcuts (has tz offset, good for Snapchat)
      3. taken_at from Shortcuts (fallback)
    """
    from datetime import datetime, timezone as dt_timezone

    # 1. EXIF datetime + offset — most accurate for native camera photos
    if item.exif:
        offset = item.exif.get("OffsetTimeOriginal") or item.exif.get("OffsetTime")
        for key in ("DateTimeOriginal", "DateTimeDigitized"):
            val = item.exif.get(key)
            if val:
                try:
                    if offset:
                        dt = datetime.strptime(f"{val}{offset}", "%Y:%m:%d %H:%M:%S%z")
                    else:
                        naive = datetime.strptime(val, "%Y:%m:%d %H:%M:%S")
                        # No offset in the EXIF: a wall-clock time. Never read it as UTC (TN-008).
                        zone = _date_created_offset(item.date_created)
                        if zone is None:
                            return _naive_local_to_utc(naive)
                        dt = naive.replace(tzinfo=zone)
                    return dt.astimezone(dt_timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                except ValueError:
                    continue

    # 2. date_created / taken_at from Shortcuts — carries tz offset, used for Snapchat etc.
    for ts in (item.date_created, item.taken_at):
        if ts:
            utc = _parse_date_field(ts)
            if utc:
                return utc

    return None


# Shortcuts' own date text (when the Format Date step is missing or set to a "style"), e.g. "21 Jul 2026 at 05:19".
_NAIVE_FORMATS = ("%d %b %Y at %H:%M:%S", "%d %b %Y at %H:%M", "%d %B %Y at %H:%M:%S", "%d %B %Y at %H:%M",
                  "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M")


def _trip_transitions() -> list:
    """The timezone changes of the trip, oldest first."""
    from database.journal import timing
    with get_conn(read_only=True) as conn:
        return timing.load_transitions(conn)


def _local_date(taken_at: str) -> str | None:
    """Calendar day of a UTC 'Z' capture time, in the timezone the trip was in at that moment.

    None if the timezones cannot be read: scripts.backfill_photo_local_date can fill it later.
    """
    from datetime import datetime, timezone as dt_timezone
    from database.journal import timing
    try:
        transitions = _trip_transitions()
    except Exception as exc:
        logger.warning("No local_date for a photo: could not read timezones: %s", exc)
        return None
    when = datetime.strptime(taken_at, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt_timezone.utc)
    return timing.to_local(transitions, when).date().isoformat()


def _naive_local_to_utc(naive: "datetime") -> str:
    """A wall-clock time with no offset: read it in the timezone the trip was in at that moment."""
    from datetime import timezone as dt_timezone
    from database.journal import timing
    try:
        transitions = _trip_transitions()
    except Exception:
        transitions = []
    tz = timing.tz_at(transitions, naive.replace(tzinfo=dt_timezone.utc))
    guess = naive.replace(tzinfo=tz).astimezone(dt_timezone.utc)
    tz = timing.tz_at(transitions, guess)          # re-check: the guess may sit across a transition
    return naive.replace(tzinfo=tz).astimezone(dt_timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_date_field(ts: str) -> str | None:
    """ISO 8601 (with or without offset) or Shortcuts' own date text -> UTC 'Z' string, else None."""
    from datetime import datetime, timezone as dt_timezone
    text = ts.strip()
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        dt = None
        for fmt in _NAIVE_FORMATS:
            try:
                dt = datetime.strptime(text, fmt)
                break
            except ValueError:
                continue
        if dt is None:
            return None
    if dt.tzinfo is None:
        return _naive_local_to_utc(dt)
    return dt.astimezone(dt_timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _resolve_source_app(item: PhotoItem) -> str | None:
    """Determine source app from album name, camera make, or UserComment."""
    # Album name is most reliable
    if item.album:
        for app in ("snapchat", "instagram", "whatsapp", "vsco", "lightroom"):
            if app in item.album.lower():
                return app

    # Empty camera make → saved by a third-party app
    # Try to identify via UserComment
    if not item.camera_make:
        if item.exif:
            raw = item.exif.get("UserComment")
            if raw:
                try:
                    decoded = b64decode(raw).decode("utf-8", errors="ignore").lower()
                    for app in ("snapchat", "instagram", "whatsapp", "vsco"):
                        if app in decoded:
                            return app
                except Exception as exc:
                    logger.debug("Failed to decode EXIF UserComment for %s: %s", item.filename, exc)
        return "unknown"

    return "camera"


def _normalise_media_type(item: PhotoItem) -> str:
    if item.is_screen_recording:
        return "screen_recording"
    if item.is_screenshot:
        return "screenshot"
    if item.duration_s:
        return "video"
    return "photo"


def _build_record(item: PhotoItem) -> tuple[PhotoMetadataRecord | None, str | None]:
    """PhotoItem -> metadata record, or (None, reason) if it cannot be stored."""
    if not item.file_path:
        logger.warning("No file_path for %s — skipping", item.filename)
        return None, "no_file_path"

    taken_at = _parse_taken_at(item)
    if not taken_at:
        logger.warning("No resolvable timestamp for %s — skipping (date_created=%r, taken_at=%r, exif_dates=%r)",
                       item.file_path, item.date_created, item.taken_at,
                       {k: (item.exif or {}).get(k) for k in ("DateTimeOriginal", "DateTimeDigitized")})
        return None, "no_timestamp"

    # Guard against Shortcuts sending 0.0 instead of null for missing GPS
    lat = item.location_lat if item.location_lat else None
    lon = item.location_lon if item.location_lon else None
    gps_source = "exif" if (lat is not None and lon is not None) else None
    place_id = get_place_id(lat, lon) if gps_source else None

    return PhotoMetadataRecord(
        file_path=item.file_path,
        taken_at=taken_at,
        local_date=_local_date(taken_at),
        is_screenshot=int(item.is_screenshot),
        is_screen_recording=int(item.is_screen_recording),
        is_favourite=int(item.is_favourite),
        filename=item.filename,
        file_extension=item.file_extension,
        file_size_bytes=item.file_size_bytes,
        date_created=item.date_created,
        latitude=lat,
        longitude=lon,
        gps_source=gps_source,
        place_id=place_id,
        media_type=_normalise_media_type(item),
        photo_type=item.photo_type or None,
        width=item.width,
        height=item.height,
        duration_s=item.duration_s,
        source_app=_resolve_source_app(item),
        camera_make=item.camera_make or None,
        camera_model=item.camera_model or None,
        album=item.album or None,
        raw_exif=item.exif,  # table.insert() handles dict → JSON serialisation
    ), None


def _insert_batch(items: list[PhotoItem]) -> None:
    inserted = 0
    skipped = 0
    no_timestamp = 0

    for item in items:
        record, reason = _build_record(item)
        if record is None:
            if reason == "no_timestamp":
                no_timestamp += 1
            else:
                skipped += 1
            continue

        was_inserted = photos_table.insert(record)
        if was_inserted:
            inserted += 1
        else:
            skipped += 1

    logger.info(
        "Photo metadata batch complete — inserted=%d, skipped=%d, no_timestamp=%d",
        inserted, skipped, no_timestamp,
    )


# Photos taken before this much older than the newest stored one are assumed to be in already. The
# overlap covers photos that reach the phone late (iCloud sync, AirDrop) with an older creation date;
# re-sending a photo is harmless because the table is unique on file_path.
CURSOR_OVERLAP = timedelta(days=1)
# But the overlap is only needed near "now": while catching up on an old backlog it just re-sends a day's
# worth of already-stored photos, which count against each run's limit. So when the newest stored photo is
# older than CATCHUP_AFTER, resume almost exactly where the last run stopped (a minute back, because
# several photos can share a timestamp).
CATCHUP_AFTER = timedelta(days=3)
CATCHUP_OVERLAP = timedelta(minutes=1)
FIRST_RUN_LOOKBACK = timedelta(days=60)      # before the trip start, when nothing is stored yet
_TS = "%Y-%m-%dT%H:%M:%SZ"


def _period_start() -> datetime:
    """Start of the current period (the trip, today) as UTC midnight."""
    p = get_current_period()
    if p is None:
        raise HTTPException(status_code=503, detail="no period is configured")
    return datetime(p.start.year, p.start.month, p.start.day, tzinfo=timezone.utc)


def _parse_start(start: Optional[str]) -> Optional[datetime]:
    """`start` for the cursor: 'trip' or 'period' (the current period's start), a date (UTC midnight) or an ISO datetime."""
    if not isinstance(start, str) or not start:      # also guards internal callers that leave a FastAPI default
        return None
    if start.strip().lower() in ("trip", "period"):
        return _period_start()
    try:
        dt = datetime.fromisoformat(start.strip().replace("Z", "+00:00"))
    except ValueError:
        raise HTTPException(status_code=422, detail="start must be 'trip', a date (YYYY-MM-DD) or an ISO datetime")
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


@router.get("/cursor", dependencies=[Depends(require_phone_token)])
def photos_cursor(kind: str = Query("metadata", pattern="^(metadata|files)$"),
                  start: Optional[str] = Query(None, description="Never resume earlier than this: 'trip' or 'period' (the current period's start), a date or an ISO datetime"),
                  from_: Optional[str] = Query(None, alias="from", description="Repair: resume EXACTLY here, overriding the cursor and `start`")):
    """Where the Photos shortcut should resume.

    The server, not the phone, owns the cursor: it is the newest stored photo minus a day of overlap,
    so it can never get stuck or drift (the old DataJar date only advanced when the whole run
    finished, and silently stopped advancing at all once a run exceeded ten photos).
    """
    # kind=files: resume after the newest photo that has a stored image (or a tombstone: a photo that was
    # deleted or could not be decoded must not be asked for again). kind=metadata: the original behaviour.
    query = ("SELECT MAX(pm.taken_at) AS newest, COUNT(*) AS n FROM photo_files pf "
             "JOIN photo_metadata pm ON pm.id = pf.photo_id") if kind == "files" \
        else "SELECT MAX(taken_at) AS newest, COUNT(*) AS n FROM photo_metadata"
    with get_conn(read_only=True) as conn:
        row = conn.execute(query).fetchone()
    now = datetime.now(timezone.utc)
    if row["newest"]:
        newest = min(datetime.strptime(row["newest"], _TS).replace(tzinfo=timezone.utc), now)   # ignore future-dated photos
        since = newest - (CURSOR_OVERLAP if now - newest <= CATCHUP_AFTER else CATCHUP_OVERLAP)
    else:
        since = _period_start() - FIRST_RUN_LOOKBACK
    floor = _parse_start(start)
    if floor is not None and floor > since:
        since = floor
    forced = _parse_start(from_)           # a one-off repair run: go back to re-send photos behind the cursor
    if forced is not None:
        since = forced
    return {"since": since.strftime(_TS), "newest_taken_at": row["newest"], "stored": row["n"]}


def parse_photos(raw) -> list[dict]:
    """Accept every shape a Shortcut can plausibly send for `photos`.

    A proper JSON list (or an already-parsed list/dict) is the contract, but Shortcuts builds this value by
    joining each photo's dictionary as text, and it is easy to end up without the surrounding brackets
    (`{...},{...}`), with only one photo (`{...}`), with objects run together (`{...}{...}`), or joined by
    some other separator (`{...};{...}`, which is what Combine Text's custom separator produces).
    Raises ValueError if nothing usable can be recovered.
    """
    if isinstance(raw, list):
        return raw
    if isinstance(raw, dict):
        return [raw]
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError("`photos` is empty")
    text = raw.strip()
    try:
        val = json.loads(text)
        return val if isinstance(val, list) else [val]
    except json.JSONDecodeError:
        pass
    try:                                   # `{...},{...}` — the brackets are missing
        val = json.loads(f"[{text}]")
        return val if isinstance(val, list) else [val]
    except json.JSONDecodeError:
        pass
    # Objects separated by anything else (`;`, `|`, a newline...), or run together: skip to each next `{`.
    decoder, out, i = json.JSONDecoder(), [], 0
    while i < len(text):
        if text[i] != "{":
            i += 1
            continue
        try:
            obj, end = decoder.raw_decode(text, i)
        except json.JSONDecodeError as e:
            raise ValueError(f"`photos` is not valid JSON (at character {e.pos}: {text[max(0, e.pos - 20):e.pos + 20]!r})")
        out.append(obj)
        i = end
    if not out:
        raise ValueError("`photos` contained no photos")
    return out


@router.post("", dependencies=[Depends(require_phone_token)])
async def upload_photos(
    request: Request,
    background_tasks: BackgroundTasks,
):
    try:
        body = await request.json()
        photos_raw = parse_photos(body["photos"] if isinstance(body, dict) else body)
    except (KeyError, ValueError, json.JSONDecodeError) as e:
        logger.warning("Photo upload rejected: %s", e)
        raise HTTPException(status_code=400, detail=f"Could not read the photo list: {e}")

    items, invalid = [], 0
    for p in photos_raw:
        try:
            items.append(PhotoItem(**p))
        except (ValidationError, TypeError) as e:
            invalid += 1
            logger.warning("Skipping an invalid photo entry: %s", str(e).splitlines()[0][:200])
    if not items:
        raise HTTPException(status_code=400, detail=f"None of the {len(photos_raw)} photo entries were valid")
    background_tasks.add_task(_insert_batch, items)
    return {"status": "success", "received": len(photos_raw), "queued": len(items), "invalid": invalid}


# ---------------------------------------------------------------------------
# Stored images
# ---------------------------------------------------------------------------

def _num(v) -> Optional[float]:
    try:
        return float(v) if v not in (None, "") else None
    except (TypeError, ValueError):
        return None


def _flag(v) -> bool:
    return str(v).strip().lower() in ("true", "yes", "1") if v is not None else False


def ingest_photo_file(data: bytes, fields: dict) -> dict:
    """Store one uploaded image and its metadata. Idempotent: the same photo (or the same bytes) twice is a no-op.

    Returns {"status": "success"|"skipped", ...}. "skipped" means the photo can never be stored (it cannot
    be decoded, or has no timestamp); it is recorded as a tombstone where possible so the Shortcut's cursor
    moves on instead of retrying it forever. Transient problems raise instead (storage not mounted).
    """
    sha = hashlib.sha256(data).hexdigest()
    if fields.get("file_path"):
        # The same photo again (a retried run): answer before decoding or needing any metadata.
        with get_conn(read_only=True) as conn:
            known = conn.execute("SELECT pm.id FROM photo_metadata pm JOIN photo_files pf ON pf.photo_id = pm.id "
                                 "WHERE pm.file_path = ?", (fields["file_path"],)).fetchone()
        if known:
            return {"status": "success", "photo_id": known[0], "duplicate": True}
    with get_conn(read_only=True) as conn:
        same_bytes = conn.execute("SELECT path, thumb_path, bytes, width, height, deleted_at, note FROM photo_files "
                                  "WHERE sha256 = ? LIMIT 1", (sha,)).fetchone()

    processed, undecodable = None, None
    if same_bytes is None:
        try:
            processed = process_image(data, cfg.PHOTO_MAX_EDGE, cfg.PHOTO_THUMB_EDGE, cfg.PHOTO_JPEG_QUALITY)
        except UnsupportedImage as e:
            undecodable = str(e)[:200]

    with get_conn(read_only=True) as conn:
        existing = conn.execute("SELECT id, taken_at FROM photo_metadata WHERE file_path = ?",
                                (fields.get("file_path"),)).fetchone() if fields.get("file_path") else None

    exif = processed.exif if processed else {}
    lat = _num(fields.get("location_lat")) or (processed.latitude if processed else None)
    lon = _num(fields.get("location_lon")) or (processed.longitude if processed else None)
    item = PhotoItem(
        filename=fields.get("filename"),
        file_path=fields.get("file_path") or f"upload/{sha[:16]}",
        file_extension=fields.get("file_extension") or "jpg",
        date_created=fields.get("date_created"), taken_at=fields.get("taken_at"),
        location_lat=lat, location_lon=lon,
        camera_make=fields.get("camera_make") or exif.get("Make"),
        camera_model=exif.get("Model"),
        album=fields.get("album"), is_favourite=_flag(fields.get("is_favourite")),
        width=processed.original_width if processed else None,
        height=processed.original_height if processed else None,
        exif=exif or None,
    )
    if existing is not None:
        # The metadata row exists (an earlier upload): trust its timestamp, so an image whose EXIF was dropped
        # and whose date field did not arrive can still be attached.
        file_path, taken_at = fields["file_path"], existing["taken_at"]
    else:
        record, reason = _build_record(item)
        if record is None:
            # Nothing to date this photo by: a problem with what the client sent, not a bad photo. Do NOT answer
            # "skipped" (the Shortcut treats that as done and the photo would be lost behind the cursor); fail
            # loudly so it is noticed and retried.
            return {"status": "error", "reason": reason,
                    "detail": "No timestamp: the image has no EXIF date and no usable date_created was sent"}
        photos_table.insert(record)
        file_path, taken_at = record.file_path, record.taken_at

    with get_conn() as conn:
        photo_id = conn.execute("SELECT id FROM photo_metadata WHERE file_path = ?", (file_path,)).fetchone()[0]
        if conn.execute("SELECT 1 FROM photo_files WHERE photo_id = ?", (photo_id,)).fetchone():
            return {"status": "success", "photo_id": photo_id, "duplicate": True}

        if undecodable:
            insert_file(conn, PhotoFileRecord(photo_id=photo_id, sha256=sha, deleted_at=_now(),
                                              note=f"undecodable: {undecodable}"))
            logger.warning("Photo %s could not be decoded (%s); recorded as skipped", file_path, undecodable)
            return {"status": "skipped", "photo_id": photo_id, "reason": "undecodable", "detail": undecodable}

        if same_bytes is not None:                               # identical bytes already stored for another photo
            insert_file(conn, PhotoFileRecord(photo_id=photo_id, sha256=sha, path=same_bytes["path"],
                                              thumb_path=same_bytes["thumb_path"], bytes=same_bytes["bytes"],
                                              width=same_bytes["width"], height=same_bytes["height"],
                                              deleted_at=same_bytes["deleted_at"], note=same_bytes["note"]))
            return {"status": "success", "photo_id": photo_id, "duplicate": True}

        storage.require_storage()
        path, thumb = storage.rel_paths(sha, taken_at)
        storage.write_bytes(path, processed.full)
        storage.write_bytes(thumb, processed.thumb)
        insert_file(conn, PhotoFileRecord(photo_id=photo_id, sha256=sha, path=path, thumb_path=thumb,
                                          bytes=len(processed.full), width=processed.width, height=processed.height))
    return {"status": "success", "photo_id": photo_id, "duplicate": False, "bytes": len(processed.full),
            "width": processed.width, "height": processed.height}


def _now() -> str:
    return datetime.now(timezone.utc).strftime(_TS)


@router.post("/file", dependencies=[Depends(require_phone_token)])
def upload_photo_file(
    file: UploadFile = File(...),
    filename: Optional[str] = Form(None), file_path: Optional[str] = Form(None),
    file_extension: Optional[str] = Form(None), date_created: Optional[str] = Form(None),
    taken_at: Optional[str] = Form(None), location_lat: Optional[str] = Form(None),
    location_lon: Optional[str] = Form(None), camera_make: Optional[str] = Form(None),
    album: Optional[str] = Form(None), is_favourite: Optional[str] = Form(None),
):
    """One photo from the Shortcut: the image (JPEG) plus its metadata as form fields. Sync on purpose, so
    FastAPI runs the CPU-bound resize in its thread pool instead of blocking the event loop."""
    try:
        storage.require_storage()
    except storage.StorageUnavailable as e:
        raise HTTPException(status_code=503, detail=str(e))
    data = file.file.read(cfg.PHOTO_MAX_UPLOAD_BYTES + 1)
    if not data:
        raise HTTPException(status_code=400, detail="Empty file")
    if len(data) > cfg.PHOTO_MAX_UPLOAD_BYTES:
        raise HTTPException(status_code=413, detail="Image too large")
    fields = dict(filename=filename or file.filename, file_path=file_path, file_extension=file_extension,
                  date_created=date_created, taken_at=taken_at, location_lat=location_lat,
                  location_lon=location_lon, camera_make=camera_make, album=album, is_favourite=is_favourite)
    started = time.monotonic()
    try:
        result = ingest_photo_file(data, fields)
    except storage.StorageUnavailable as e:
        raise HTTPException(status_code=503, detail=str(e))
    logger.info("Photo file %s: %s%s, received %.0f KB, server time %.2fs; fields sent: %s",
                fields.get("filename") or file.filename, result["status"],
                " (duplicate)" if result.get("duplicate") else "", len(data) / 1024, time.monotonic() - started,
                ",".join(k for k in ("date_created", "location_lat", "location_lon", "camera_make", "album", "file_path")
                         if fields.get(k) not in (None, "")) or "none")
    if result["status"] == "error":
        raise HTTPException(status_code=422, detail=result["detail"])
    return result


class HideBody(BaseModel):
    hidden: bool = True


@router.get("/{photo_id}", dependencies=[Depends(require_upload_token)])
def photo_info(photo_id: int):
    with get_conn(read_only=True) as conn:
        row = conn.execute("""
            SELECT pm.id, pm.taken_at, pm.latitude, pm.longitude, pf.width, pf.height, pf.hidden, pf.deleted_at,
                   pf.path IS NOT NULL AS has_file, pc.comment AS comment, COALESCE(pc.trevor_visible, 0) AS comment_trevor
            FROM photo_metadata pm LEFT JOIN photo_files pf ON pf.photo_id = pm.id
            LEFT JOIN photo_comments pc ON pc.photo_id = pm.id WHERE pm.id = ?""",
                           (photo_id,)).fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="Photo not found")
    return dict(row)


class RedescribeBody(BaseModel):
    queued: bool = True


@router.post("/{photo_id}/redescribe", dependencies=[Depends(require_upload_token)])
def redescribe_photo(photo_id: int, body: RedescribeBody):
    """Ask for this photo to be described again, or cancel that. The photo is described the next time the
    describe-photos flow runs (weekly, or "describe now" from Prefect), which wakes the GPU PC if needed. Only a stored,
    visible photo can be queued: a hidden one is never described."""
    with get_conn() as conn:
        row = conn.execute("""SELECT pf.path AS path, pf.hidden AS hidden, pf.deleted_at AS deleted_at FROM photo_metadata pm
                              LEFT JOIN photo_files pf ON pf.photo_id = pm.id WHERE pm.id = ?""", (photo_id,)).fetchone()
        if row is None or row["deleted_at"] or not row["path"]:
            raise HTTPException(status_code=404, detail="No stored photo with that id")
        if body.queued:
            if row["hidden"]:
                raise HTTPException(status_code=409, detail="This photo is hidden; unhide it first (hidden photos are never described)")
            conn.execute("INSERT OR IGNORE INTO photo_redescribe_queue (photo_id, requested_at) VALUES (?, ?)",
                         (photo_id, _now()))
        else:
            conn.execute("DELETE FROM photo_redescribe_queue WHERE photo_id = ?", (photo_id,))
    return {"status": "success", "photo_id": photo_id, "queued": body.queued}


COMMENT_MAX = 500


class CommentBody(BaseModel):
    comment: str = Field("", max_length=COMMENT_MAX)
    trevor_visible: bool = False


def clean_comment(text: str) -> str:
    """Trim, drop control characters other than newlines, and cap at COMMENT_MAX."""
    kept = "".join(ch for ch in (text or "") if ch == "\n" or ch >= " ")
    return kept.strip()[:COMMENT_MAX]


@router.post("/{photo_id}/comment", dependencies=[Depends(require_upload_token)])
def comment_photo(photo_id: int, body: CommentBody):
    """Set or clear the owner's comment on a photo. An empty comment deletes it.

    `trevor_visible` is stored per photo and defaults to off. It only takes effect while the photo is not hidden or
    deleted: Trevor reads comments through photos_visible, which has no row for a hidden photo."""
    text = clean_comment(body.comment)
    with get_conn() as conn:
        row = conn.execute("""SELECT pf.hidden AS hidden, pf.deleted_at AS deleted_at FROM photo_metadata pm
                              LEFT JOIN photo_files pf ON pf.photo_id = pm.id WHERE pm.id = ?""", (photo_id,)).fetchone()
        if row is None or row["deleted_at"]:
            raise HTTPException(status_code=404, detail="No photo with that id")
        if not text:
            conn.execute("DELETE FROM photo_comments WHERE photo_id = ?", (photo_id,))
            return {"status": "success", "photo_id": photo_id, "comment": None, "trevor_visible": False,
                    "trevor_can_read": False}
        conn.execute("""INSERT INTO photo_comments (photo_id, comment, trevor_visible, updated_at) VALUES (?,?,?,?)
                        ON CONFLICT(photo_id) DO UPDATE SET comment = excluded.comment,
                        trevor_visible = excluded.trevor_visible, updated_at = excluded.updated_at""",
                     (photo_id, text, int(body.trevor_visible), _now()))
    return {"status": "success", "photo_id": photo_id, "comment": text, "trevor_visible": body.trevor_visible,
            "trevor_can_read": bool(body.trevor_visible) and not row["hidden"]}


@router.post("/{photo_id}/hide", dependencies=[Depends(require_upload_token)])
def hide_photo(photo_id: int, body: HideBody, background_tasks: BackgroundTasks):
    """Hidden photos stay on disk but are kept out of the dashboard galleries, Trevor and any release.
    Trevor's photo-description index is reconciled straight away (it also re-checks visibility on every search)."""
    with get_conn() as conn:
        n = conn.execute("UPDATE photo_files SET hidden = ? WHERE photo_id = ? AND deleted_at IS NULL",
                         (int(body.hidden), photo_id)).rowcount
    if not n:
        raise HTTPException(status_code=404, detail="No stored photo with that id")
    background_tasks.add_task(reconcile_after_change)
    return {"status": "success", "photo_id": photo_id, "hidden": body.hidden}


@router.delete("/{photo_id}", dependencies=[Depends(require_upload_token)])
def delete_photo(photo_id: int, background_tasks: BackgroundTasks):
    """Remove the files and keep a tombstone, so the Shortcut never uploads this photo again."""
    with get_conn() as conn:
        if not conn.execute("SELECT 1 FROM photo_metadata WHERE id = ?", (photo_id,)).fetchone():
            raise HTTPException(status_code=404, detail="Photo not found")
        conn.execute("DELETE FROM photo_comments WHERE photo_id = ?", (photo_id,))      # a deleted photo keeps no comment
        conn.execute("DELETE FROM photo_descriptions WHERE photo_id = ?", (photo_id,))  # nor any description
        conn.execute("DELETE FROM photo_redescribe_queue WHERE photo_id = ?", (photo_id,))
        row = conn.execute("SELECT path, thumb_path FROM photo_files WHERE photo_id = ?", (photo_id,)).fetchone()
        if row is None:                                           # metadata-only photo: still never re-upload it
            insert_file(conn, PhotoFileRecord(photo_id=photo_id, sha256=f"none:{photo_id}", deleted_at=_now(),
                                              note="deleted by user"))
        else:
            conn.execute("UPDATE photo_files SET path = NULL, thumb_path = NULL, hidden = 0, deleted_at = ?, "
                         "note = 'deleted by user' WHERE photo_id = ?", (_now(), photo_id))
            if row["path"]:
                shared = conn.execute("SELECT 1 FROM photo_files WHERE path = ? AND photo_id != ?",
                                      (row["path"], photo_id)).fetchone()
                if not shared:                                    # another photo may use the same content
                    storage.remove(row["path"]); storage.remove(row["thumb_path"])
    background_tasks.add_task(reconcile_after_change)
    return {"status": "success", "photo_id": photo_id}
