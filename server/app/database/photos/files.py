"""
database/photos/files.py
~~~~~~~~~~~~~~~~~~~~~~~~
photo_files — the stored image for a photo_metadata row.

The SSD database holds only paths; the files (a ~1600 px compressed copy and a 400 px thumbnail, EXIF and GPS
stripped) live on the HDD under PHOTOS_DIR, content-addressed by the SHA-256 of the uploaded bytes.

Three states per photo:
  stored     path/thumb_path set, deleted_at NULL
  hidden     stored, but hidden = 1: kept out of the dashboard galleries, Trevor and any release
  tombstone  deleted_at set, files removed. The row stays so the sha is remembered and the Shortcut's
             server-owned cursor never asks for the photo again. Also used for photos that cannot be
             decoded (note says why) so one bad photo cannot block the backfill.
"""

from dataclasses import dataclass
from typing import Optional

from database.base import BaseTable
from database.connection import get_conn


@dataclass
class PhotoFileRecord:
    photo_id: int
    sha256: str
    path: Optional[str] = None          # relative to PHOTOS_DIR
    thumb_path: Optional[str] = None
    bytes: Optional[int] = None
    width: Optional[int] = None
    height: Optional[int] = None
    hidden: int = 0
    deleted_at: Optional[str] = None
    note: Optional[str] = None


# What Trevor (and anything else that must respect "hidden") may read about photos. A hidden or deleted photo is absent,
# and nothing here points at the stored file (no paths, filename, raw EXIF or note). Photos with no stored image yet
# (no photo_files row) are visible: only a stored photo can be hidden.
#
# `description*` come from the current text description written on the owner's GPU PC (ml/photos, flow describe-photos):
# only a description with status 'ok' is shown (a flagged one, which may describe a person, is not). The base table
# photo_descriptions is unreadable to Trevor outside this view (Trevor's PHOTO_BASE_TABLES).
#
# `comment` is the owner's own note about the photo, and is shown ONLY when the owner switched "Trevor can read this"
# on for that photo (photo_comments.trevor_visible = 1); otherwise it is NULL. This view is the single door: a hidden
# photo has no row here at all, so its comment can never be read, whatever the toggle says. The base table
# photo_comments must stay unreadable to Trevor outside this view (Trevor's db_client lists it in PHOTO_BASE_TABLES).
PHOTOS_VISIBLE_VIEW = "photos_visible"
PHOTOS_VISIBLE_SQL = f"""
    CREATE VIEW {PHOTOS_VISIBLE_VIEW} AS
    SELECT pm.id AS photo_id, pm.taken_at, pm.local_date, pm.latitude, pm.longitude, pm.place_id,
           pm.media_type, pm.photo_type, pm.width, pm.height, pm.duration_s,
           pm.is_screenshot, pm.is_screen_recording, pm.is_favourite,
           pm.source_app, pm.camera_make, pm.camera_model, pm.album,
           pm.sentiment_score, pm.dominant_emotion,
           CASE WHEN pc.trevor_visible = 1 THEN pc.comment END AS comment,
           pd.summary AS description, pd.place_type AS description_place_type, pd.group_size AS description_group,
           pd.occasion AS description_occasion, pd.keywords_json AS description_keywords
    FROM photo_metadata pm
    LEFT JOIN photo_files pf ON pf.photo_id = pm.id
    LEFT JOIN photo_comments pc ON pc.photo_id = pm.id
    LEFT JOIN photo_descriptions pd ON pd.photo_id = pm.id AND pd.is_current = 1 AND pd.status = 'ok'
    WHERE COALESCE(pf.hidden, 0) = 0 AND pf.deleted_at IS NULL
"""


class PhotoFilesTable(BaseTable[PhotoFileRecord]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS photo_files (
                    photo_id    INTEGER PRIMARY KEY REFERENCES photo_metadata(id) ON DELETE CASCADE,
                    sha256      TEXT NOT NULL,
                    path        TEXT,
                    thumb_path  TEXT,
                    bytes       INTEGER,
                    width       INTEGER,
                    height      INTEGER,
                    hidden      INTEGER NOT NULL DEFAULT 0,
                    deleted_at  TEXT,
                    note        TEXT,
                    created_at  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
                )
            """)
            conn.execute("CREATE INDEX IF NOT EXISTS idx_photo_files_sha ON photo_files(sha256)")
            # The owner's short comment on a photo (set from the Dashboard). Private by default: only a row with
            # trevor_visible = 1 is ever shown to Trevor, and only through photos_visible below.
            conn.execute("""
                CREATE TABLE IF NOT EXISTS photo_comments (
                    photo_id       INTEGER PRIMARY KEY REFERENCES photo_metadata(id) ON DELETE CASCADE,
                    comment        TEXT NOT NULL,
                    trevor_visible INTEGER NOT NULL DEFAULT 0 CHECK (trevor_visible IN (0, 1)),
                    updated_at     TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
                )
            """)
            # Text descriptions of photos, written by a vision model on the owner's GPU PC (ml/photos). Trevor reads them
            # only through photos_visible, and only the current 'ok' row per photo. first_draft is the model's reply
            # before the one-time rewrite, kept for audit; it never leaves TravelNet.
            conn.execute("""
                CREATE TABLE IF NOT EXISTS photo_descriptions (
                    id             INTEGER PRIMARY KEY,
                    photo_id       INTEGER NOT NULL REFERENCES photo_metadata(id) ON DELETE CASCADE,
                    model          TEXT NOT NULL,
                    prompt_version TEXT NOT NULL,
                    status         TEXT NOT NULL CHECK (status IN ('ok', 'flagged', 'skipped_burst', 'error')),
                    summary        TEXT,
                    place_type     TEXT,
                    group_size     TEXT,
                    occasion       TEXT,
                    keywords_json  TEXT,
                    context_json   TEXT,
                    rewritten      INTEGER NOT NULL DEFAULT 0,
                    flagged_json   TEXT,
                    first_draft    TEXT,
                    error          TEXT,
                    seconds        REAL,
                    gpu_share      REAL,
                    is_current     INTEGER NOT NULL DEFAULT 1 CHECK (is_current IN (0, 1)),
                    created_at     TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
                    UNIQUE (photo_id, model, prompt_version)
                )
            """)
            conn.execute("CREATE INDEX IF NOT EXISTS idx_photo_descriptions_current ON photo_descriptions(photo_id, is_current)")
            # Photos the owner asked to have described again (Dashboard lightbox). The next describe-photos run picks
            # them up even though they already have a description, and removes the row when it saves a new result.
            conn.execute("""
                CREATE TABLE IF NOT EXISTS photo_redescribe_queue (
                    photo_id     INTEGER PRIMARY KEY REFERENCES photo_metadata(id) ON DELETE CASCADE,
                    requested_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
                )
            """)
            # Re-created on every start so the definition always matches this file.
            conn.execute(f"DROP VIEW IF EXISTS {PHOTOS_VISIBLE_VIEW}")
            conn.execute(PHOTOS_VISIBLE_SQL)

    def insert(self, record: PhotoFileRecord) -> None:
        with get_conn() as conn:
            insert_file(conn, record)


def insert_file(conn, r: PhotoFileRecord) -> bool:
    """INSERT OR IGNORE (one file row per photo). Returns True if added."""
    cur = conn.execute("""
        INSERT OR IGNORE INTO photo_files
            (photo_id, sha256, path, thumb_path, bytes, width, height, hidden, deleted_at, note)
        VALUES (?,?,?,?,?,?,?,?,?,?)""",
        (r.photo_id, r.sha256, r.path, r.thumb_path, r.bytes, r.width, r.height, r.hidden, r.deleted_at, r.note))
    return cur.rowcount > 0


table = PhotoFilesTable()
