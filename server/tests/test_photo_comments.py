"""Photo comments: stored per photo, private by default, and readable by Trevor only through photos_visible when the
owner switched it on AND the photo is not hidden or deleted."""
import io
import sqlite3
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from PIL import Image

import config.general as cfg
from auth import require_phone_token, require_trevor_token, require_upload_token
from database.journal import manage
from database.photos.files import PhotoFilesTable, PHOTOS_VISIBLE_VIEW
from database.photos.table import PhotoMetadataTable
from upload.photos import router as photos_router


def make_jpeg():
    buf = io.BytesIO()
    Image.new("RGB", (800, 600), (30, 90, 200)).save(buf, "JPEG")
    return buf.getvalue()


@pytest.fixture
def client(tmp_path):
    path = tmp_path / "t.db"
    c = sqlite3.connect(path); c.execute("CREATE TABLE places (id INTEGER PRIMARY KEY)")
    c.execute("INSERT INTO places (id) VALUES (7)"); c.commit(); c.close()

    def get_conn(*a, **k):
        c = sqlite3.connect(path); c.row_factory = sqlite3.Row
        c.execute("PRAGMA foreign_keys = ON;"); return c

    photos = tmp_path / "photos"; photos.mkdir()
    with patch("database.photos.table.get_conn", get_conn):
        PhotoMetadataTable().init()
    with patch("database.photos.files.get_conn", get_conn):
        PhotoFilesTable().init()
    app = FastAPI()
    app.include_router(photos_router.router, prefix="/upload/photos")
    for guard in (require_upload_token, require_phone_token, require_trevor_token):
        app.dependency_overrides[guard] = lambda: None
    with patch.object(photos_router, "get_conn", get_conn), patch("database.photos.table.get_conn", get_conn), \
         patch("database.photos.files.get_conn", get_conn), patch.object(photos_router, "get_place_id", lambda a, b: 7), \
         patch.object(cfg, "PHOTOS_DIR", photos), patch.object(cfg, "PHOTOS_REQUIRE_MOUNT", False):
        c = TestClient(app); c.get_conn = get_conn; c.photos = photos
        yield c


def up(client, data=None, **fields):
    # The Shortcut always sends the creation date, so photos whose EXIF was dropped still get a timestamp.
    fields = {"file_path": "/var/mobile/IMG_0001.JPG", "filename": "IMG_0001",
              "date_created": "2026-09-05T20:04:02-07:00", **fields}
    return client.post("/upload/photos/file", files={"file": ("p.jpg", data or make_jpeg(), "image/jpeg")}, data=fields)




def up(client, n=1):
    fields = {"file_path": f"/var/mobile/IMG_000{n}.JPG", "filename": f"IMG_000{n}",
              "date_created": f"2026-09-0{n}T12:00:00-07:00"}
    data = Image.new("RGB", (800 + n, 600), (30 * n, 90, 200))          # different bytes per photo
    buf = io.BytesIO(); data.save(buf, "JPEG")
    r = client.post("/upload/photos/file", files={"file": ("p.jpg", buf.getvalue(), "image/jpeg")}, data=fields)
    assert r.status_code == 200, r.text
    return r.json()["photo_id"]


def put(client, pid, comment, trevor=False):
    return client.post(f"/upload/photos/{pid}/comment", json={"comment": comment, "trevor_visible": trevor})


def trevor_sees(client, pid):
    """What Trevor's door (the view) shows for this photo: None if the row is absent, else the comment column."""
    c = client.get_conn()
    r = c.execute(f"SELECT comment FROM {PHOTOS_VISIBLE_VIEW} WHERE photo_id = ?", (pid,)).fetchone()
    c.close()
    return "ABSENT" if r is None else r["comment"]


def stored(client, pid):
    c = client.get_conn()
    r = c.execute("SELECT comment, trevor_visible FROM photo_comments WHERE photo_id = ?", (pid,)).fetchone()
    c.close()
    return None if r is None else (r["comment"], r["trevor_visible"])


def test_comment_is_saved_private_by_default(client):
    pid = up(client)
    r = put(client, pid, "  Best coffee of the trip  ").json()
    assert r == {"status": "success", "photo_id": pid, "comment": "Best coffee of the trip", "trevor_visible": False,
                 "trevor_can_read": False}
    assert stored(client, pid) == ("Best coffee of the trip", 0)
    assert trevor_sees(client, pid) is None                       # the photo is visible to Trevor, the comment is not


def test_trevor_reads_the_comment_only_when_the_toggle_is_on(client):
    pid = up(client)
    r = put(client, pid, "Sunrise from the ferry", trevor=True).json()
    assert r["trevor_visible"] is True and r["trevor_can_read"] is True
    assert trevor_sees(client, pid) == "Sunrise from the ferry"
    put(client, pid, "Sunrise from the ferry", trevor=False)
    assert trevor_sees(client, pid) is None
    assert stored(client, pid) == ("Sunrise from the ferry", 0)       # still stored for the owner


def test_a_hidden_photo_is_never_readable_even_with_the_toggle_on(client):
    pid = up(client)
    put(client, pid, "Private moment", trevor=True)
    client.post(f"/upload/photos/{pid}/hide", json={"hidden": True})
    assert trevor_sees(client, pid) == "ABSENT"                       # no row at all in Trevor's view
    r = put(client, pid, "Private moment, edited", trevor=True).json()
    assert r["trevor_visible"] is True and r["trevor_can_read"] is False
    assert trevor_sees(client, pid) == "ABSENT"
    client.post(f"/upload/photos/{pid}/hide", json={"hidden": False})
    assert trevor_sees(client, pid) == "Private moment, edited"       # visible again, toggle still on


def test_a_visible_photo_can_have_a_comment_trevor_cannot_read_next_to_one_it_can(client):
    a, b = up(client, 1), up(client, 2)
    put(client, a, "for Trevor", trevor=True)
    put(client, b, "just for me", trevor=False)
    assert (trevor_sees(client, a), trevor_sees(client, b)) == ("for Trevor", None)


def test_editing_replaces_and_an_empty_comment_clears_it(client):
    pid = up(client)
    put(client, pid, "first")
    put(client, pid, "second", trevor=True)
    assert stored(client, pid) == ("second", 1)
    for blank in ("", "   ", "\n\t "):
        put(client, pid, "again")
        r = put(client, pid, blank).json()
        assert r["comment"] is None and r["trevor_can_read"] is False
        assert stored(client, pid) is None and trevor_sees(client, pid) is None


def test_limits_and_cleaning(client):
    pid = up(client)
    assert put(client, pid, "x" * 500).status_code == 200
    assert put(client, pid, "x" * 501).status_code == 422
    r = put(client, pid, "line one\nline two\x00\x07 end").json()
    assert r["comment"] == "line one\nline two end"                     # newline kept, control characters dropped


def test_unknown_and_deleted_photos_are_404_and_deleting_removes_the_comment(client):
    assert put(client, 9999, "nope").status_code == 404
    pid = up(client)
    put(client, pid, "will vanish", trevor=True)
    assert client.delete(f"/upload/photos/{pid}").status_code == 200
    assert stored(client, pid) is None
    assert put(client, pid, "too late").status_code == 404
    assert trevor_sees(client, pid) == "ABSENT"


def test_photo_info_and_the_day_listing_carry_the_comment_and_flag(client):
    pid = up(client)
    put(client, pid, "hello", trevor=True)
    info = client.get(f"/upload/photos/{pid}").json()
    assert info["comment"] == "hello" and info["comment_trevor"] == 1
    c = client.get_conn()
    day = manage.day_photos(c, "2026-09-01T00:00:00Z", "2026-09-03T00:00:00Z")
    c.close()
    assert day and day[0]["comment"] == "hello" and day[0]["comment_trevor"] == 1 and day[0]["hidden"] == 0


def test_the_day_listing_still_works_for_photos_without_comments(client):
    up(client)
    c = client.get_conn()
    day = manage.day_photos(c, "2026-09-01T00:00:00Z", "2026-09-03T00:00:00Z")
    c.close()
    assert day[0]["comment"] is None and day[0]["comment_trevor"] == 0


def test_deleting_the_photo_row_cascades_to_the_comment(client):
    pid = up(client)
    put(client, pid, "cascade")
    c = client.get_conn()
    c.execute("DELETE FROM photo_metadata WHERE id = ?", (pid,)); c.commit(); c.close()
    assert stored(client, pid) is None


def test_trevor_toggle_must_be_0_or_1(client):
    pid = up(client)
    c = client.get_conn()
    with pytest.raises(sqlite3.IntegrityError):
        c.execute("INSERT INTO photo_comments (photo_id, comment, trevor_visible) VALUES (?, 'x', 2)", (pid,))
    c.close()


def test_the_day_listing_survives_a_database_without_the_comments_table(client):
    pid = up(client)
    c = client.get_conn()
    c.execute("DROP VIEW IF EXISTS photos_visible"); c.execute("DROP TABLE photo_comments"); c.commit()
    day = manage.day_photos(c, "2026-09-01T00:00:00Z", "2026-09-03T00:00:00Z")
    c.close()
    assert [d["id"] for d in day] == [pid] and day[0]["comment"] is None and day[0]["comment_trevor"] == 0

# ---- ask for a photo to be described again ---------------------------------------------------------------------

def queued(client):
    c = client.get_conn()
    rows = [r[0] for r in c.execute("SELECT photo_id FROM photo_redescribe_queue ORDER BY photo_id")]
    c.close()
    return rows


def test_redescribe_can_be_queued_and_cancelled(client):
    pid = up(client)
    r = client.post(f"/upload/photos/{pid}/redescribe", json={})
    assert r.status_code == 200 and r.json() == {"status": "success", "photo_id": pid, "queued": True}
    assert queued(client) == [pid]
    assert client.post(f"/upload/photos/{pid}/redescribe", json={"queued": True}).status_code == 200   # twice is fine
    assert queued(client) == [pid]
    assert client.post(f"/upload/photos/{pid}/redescribe", json={"queued": False}).json()["queued"] is False
    assert queued(client) == []


def test_redescribe_refuses_unknown_hidden_and_deleted_photos(client):
    assert client.post("/upload/photos/999/redescribe", json={}).status_code == 404
    pid = up(client)
    client.post(f"/upload/photos/{pid}/hide", json={"hidden": True})
    assert client.post(f"/upload/photos/{pid}/redescribe", json={}).status_code == 409           # never described while hidden
    assert client.post(f"/upload/photos/{pid}/redescribe", json={"queued": False}).status_code == 200   # but can be cancelled
    client.post(f"/upload/photos/{pid}/hide", json={"hidden": False})
    assert client.post(f"/upload/photos/{pid}/redescribe", json={}).status_code == 200
    assert client.delete(f"/upload/photos/{pid}").status_code == 200
    assert queued(client) == []                                                                  # a deleted photo keeps no request
    assert client.post(f"/upload/photos/{pid}/redescribe", json={}).status_code == 404
