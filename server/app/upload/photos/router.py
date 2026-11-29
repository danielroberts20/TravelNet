import logging
from base64 import b64decode
from datetime import datetime, timedelta, timezone

from auth import require_upload_token
from pydantic import BaseModel
from fastapi import APIRouter, Depends, BackgroundTasks, HTTPException, Request
from pydantic import ValidationError, field_validator
import json
import config.general as cfg
from database.connection import get_conn
from database.photos.table import table as photos_table, PhotoMetadataRecord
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

def _parse_taken_at(item: PhotoItem) -> str | None:
    """Resolve best available timestamp, normalised to ISO 8601 UTC Z suffix.

    Priority:
      1. EXIF DateTimeOriginal/DateTimeDigitized + OffsetTimeOriginal (most accurate)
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
                        dt = datetime.strptime(val, "%Y:%m:%d %H:%M:%S")
                    return dt.astimezone(dt_timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                except ValueError:
                    continue

    # 2. date_created / taken_at from Shortcuts — carries tz offset, used for Snapchat etc.
    for ts in (item.date_created, item.taken_at):
        if ts:
            try:
                dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
                return dt.astimezone(dt_timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            except ValueError:
                continue

    return None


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


def _insert_batch(items: list[PhotoItem]) -> None:
    inserted = 0
    skipped = 0
    no_timestamp = 0

    for item in items:
        if not item.file_path:
            logger.warning("No file_path for %s — skipping", item.filename)
            skipped += 1
            continue

        taken_at = _parse_taken_at(item)
        if not taken_at:
            logger.warning("No resolvable timestamp for %s — skipping", item.file_path)
            no_timestamp += 1
            continue

        # Guard against Shortcuts sending 0.0 instead of null for missing GPS
        lat = item.location_lat if item.location_lat else None
        lon = item.location_lon if item.location_lon else None
        gps_source = "exif" if (lat is not None and lon is not None) else None
        place_id = get_place_id(lat, lon) if gps_source else None

        record = PhotoMetadataRecord(
            file_path=item.file_path,
            taken_at=taken_at,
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
        )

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


@router.get("/cursor", dependencies=[Depends(require_upload_token)])
def photos_cursor():
    """Where the Photos shortcut should resume.

    The server, not the phone, owns the cursor: it is the newest stored photo minus a day of overlap,
    so it can never get stuck or drift (the old DataJar date only advanced when the whole run
    finished, and silently stopped advancing at all once a run exceeded ten photos).
    """
    with get_conn(read_only=True) as conn:
        row = conn.execute("SELECT MAX(taken_at) AS newest, COUNT(*) AS n FROM photo_metadata").fetchone()
    now = datetime.now(timezone.utc)
    if row["newest"]:
        newest = min(datetime.strptime(row["newest"], _TS).replace(tzinfo=timezone.utc), now)   # ignore future-dated photos
        since = newest - (CURSOR_OVERLAP if now - newest <= CATCHUP_AFTER else CATCHUP_OVERLAP)
    else:
        since = cfg.TRAVEL_START_DATE.replace(tzinfo=timezone.utc) - FIRST_RUN_LOOKBACK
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


@router.post("", dependencies=[Depends(require_upload_token)])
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