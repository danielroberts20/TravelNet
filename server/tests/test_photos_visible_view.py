"""photos_visible: the only way Trevor may see photos. Hidden and deleted photos are absent; no file pointers leak."""
import sqlite3
from unittest.mock import patch

import pytest

from database.photos.files import PhotoFilesTable, PHOTOS_VISIBLE_VIEW
from database.photos.table import PhotoMetadataTable


@pytest.fixture
def conn(tmp_path):
    path = tmp_path / "t.db"

    def get_conn(*a, **k):
        c = sqlite3.connect(path)
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA foreign_keys = ON;")
        return c

    c = get_conn()
    c.execute("CREATE TABLE places (id INTEGER PRIMARY KEY)")
    c.commit()
    c.close()
    with patch("database.photos.table.get_conn", get_conn):
        PhotoMetadataTable().init()
    with patch("database.photos.files.get_conn", get_conn):
        PhotoFilesTable().init()
        PhotoFilesTable().init()          # re-running init must not fail (the view is re-created)
    c = get_conn()
    for i in range(1, 6):
        c.execute("INSERT INTO photo_metadata (id, file_path, taken_at, is_screenshot, is_screen_recording, is_favourite,"
                  " raw_exif, filename, latitude, longitude) VALUES (?,?,?,0,0,0,?,?,?,?)",
                  (i, f"/private/IMG_{i}.HEIC", f"2026-09-0{i}T10:00:00Z", '{"Make":"Apple"}', f"IMG_{i}.HEIC", -37.8, 145.0))
    # 1: stored+visible, 2: stored+hidden, 3: deleted tombstone, 4: no stored image yet, 5: stored+visible
    files = [(1, "a", "2026/09/a.jpg", 0, None, "note-1"), (2, "b", "2026/09/b.jpg", 1, None, "secret note"),
             (3, "c", None, 0, "2026-09-10T00:00:00Z", "deleted"), (5, "e", "2026/09/e.jpg", 0, None, None)]
    for pid, sha, path, hidden, deleted, note in files:
        c.execute("INSERT INTO photo_files (photo_id, sha256, path, hidden, deleted_at, note) VALUES (?,?,?,?,?,?)",
                  (pid, sha, path, hidden, deleted, note))
    c.commit()
    yield c
    c.close()


def ids(conn):
    return [r[0] for r in conn.execute(f"SELECT photo_id FROM {PHOTOS_VISIBLE_VIEW} ORDER BY photo_id")]


def test_hidden_and_deleted_photos_are_absent(conn):
    assert ids(conn) == [1, 4, 5]


def test_photo_without_a_stored_image_yet_is_visible(conn):
    assert 4 in ids(conn)


def test_hiding_a_photo_removes_it_and_unhiding_restores_it(conn):
    conn.execute("UPDATE photo_files SET hidden = 1 WHERE photo_id = 1")
    assert ids(conn) == [4, 5]
    conn.execute("UPDATE photo_files SET hidden = 0 WHERE photo_id = 1")
    assert ids(conn) == [1, 4, 5]


def test_no_file_pointers_or_raw_metadata_are_exposed(conn):
    cols = {r[1] for r in conn.execute(f"PRAGMA table_info({PHOTOS_VISIBLE_VIEW})")}
    assert not cols & {"file_path", "filename", "raw_exif", "note", "path", "thumb_path", "sha256", "hidden",
                       "trevor_visible", "updated_at"}
    assert {"photo_id", "taken_at", "latitude", "longitude", "place_id", "comment"} <= cols


def test_comment_is_null_unless_the_owner_shared_it_and_absent_for_hidden_photos(conn):
    for pid, text, shared in [(1, "shared note", 1), (2, "hidden photo, shared", 1), (5, "private note", 0)]:
        conn.execute("INSERT INTO photo_comments (photo_id, comment, trevor_visible) VALUES (?,?,?)", (pid, text, shared))
    rows = {r[0]: r[1] for r in conn.execute(f"SELECT photo_id, comment FROM {PHOTOS_VISIBLE_VIEW}")}
    assert rows == {1: "shared note", 4: None, 5: None}          # 2 is hidden: absent; 5 is private: NULL; 4 has none
    assert not [r for r in conn.execute(f"SELECT * FROM {PHOTOS_VISIBLE_VIEW} WHERE comment LIKE '%hidden%'")]
