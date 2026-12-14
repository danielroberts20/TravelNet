"""Stored photo images: processing, the upload endpoint, tombstones, hide/delete, and the files cursor."""
import io
import sqlite3
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from PIL import Image

import config.general as cfg
from auth import require_phone_token, require_trevor_token, require_upload_token
from database.photos.files import PhotoFilesTable
from database.photos.table import PhotoMetadataTable
from upload.photos import imaging, router as photos_router, storage

TS = "%Y-%m-%dT%H:%M:%SZ"


def make_jpeg(w=3000, h=2000, orient=1, exif=True, colour=(200, 40, 40)) -> bytes:
    im = Image.new("RGB", (w, h), colour)
    buf = io.BytesIO()
    if exif:
        ex = Image.Exif()
        ex[0x010F] = "Apple"; ex[0x0110] = "iPhone 15"; ex[0x0112] = orient
        ex.get_ifd(0x8769).update({0x9003: "2026:09:05 20:04:02", 0x9011: "-07:00"})
        ex.get_ifd(0x8825).update({1: "N", 2: (47.0, 36.0, 32.0), 3: "W", 4: (122.0, 20.0, 21.0)})
        im.save(buf, "JPEG", exif=ex)
    else:
        im.save(buf, "JPEG")
    return buf.getvalue()


# ---- image processing ------------------------------------------------------------------------------------------------

def test_processing_shrinks_strips_metadata_and_keeps_what_is_worth_keeping():
    p = imaging.process_image(make_jpeg(orient=6), 1600, 400, 70)
    assert max(p.width, p.height) == 1600 and (p.original_width, p.original_height) == (3000, 2000)
    assert (p.width, p.height) == (1067, 1600)                       # orientation 6 baked in: portrait now
    assert max(Image.open(io.BytesIO(p.thumb)).size) == 400
    assert len(Image.open(io.BytesIO(p.full)).getexif()) == 0       # no EXIF, so no GPS, in the stored copy
    assert p.exif == {"Make": "Apple", "Model": "iPhone 15", "DateTimeOriginal": "2026:09:05 20:04:02",
                      "OffsetTimeOriginal": "-07:00"}
    assert (round(p.latitude, 3), round(p.longitude, 3)) == (47.609, -122.339)


def test_small_images_are_never_enlarged_and_exif_free_images_work():
    p = imaging.process_image(make_jpeg(800, 600, exif=False), 1600, 400, 70)
    assert (p.width, p.height) == (800, 600) and p.exif == {} and p.latitude is None


def test_undecodable_input_is_reported_as_unsupported():
    for junk in (b"not an image", b"", b"\x00\x00\x00\x18ftypheic" + b"\x00" * 40):          # incl. a HEIC header
        with pytest.raises(imaging.UnsupportedImage):
            imaging.process_image(junk, 1600, 400, 70)


# ---- storage paths -----------------------------------------------------------------------------------------------------

def test_paths_are_content_addressed_by_taken_month_and_cannot_escape(tmp_path):
    assert storage.rel_paths("ab12cd34ef567890ffff", "2026-09-05T03:04:02Z") == \
        ("2026/09/ab12cd34ef567890.jpg", "thumbs/2026/09/ab12cd34ef567890.jpg")
    with patch.object(cfg, "PHOTOS_DIR", tmp_path):
        with pytest.raises(ValueError):
            storage.resolve("../../etc/passwd")
        storage.write_bytes("2026/09/x.jpg", b"data")
        assert (tmp_path / "2026/09/x.jpg").read_bytes() == b"data"
        assert not list(tmp_path.rglob("*.tmp"))                           # atomic write leaves no temp file
        storage.remove("2026/09/x.jpg"); storage.remove("2026/09/x.jpg")    # removing twice is fine


def test_storage_refuses_to_write_when_the_volume_is_not_mounted(tmp_path):
    with patch.object(cfg, "PHOTOS_DIR", tmp_path), patch.object(cfg, "PHOTOS_REQUIRE_MOUNT", True):
        with pytest.raises(storage.StorageUnavailable):                     # a plain folder is not a mount point
            storage.require_storage()
    with patch.object(cfg, "PHOTOS_DIR", tmp_path / "missing"), patch.object(cfg, "PHOTOS_REQUIRE_MOUNT", False):
        with pytest.raises(storage.StorageUnavailable):
            storage.require_storage()


# ---- the endpoint ------------------------------------------------------------------------------------------------------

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


def row(client, sql, *a):
    c = client.get_conn(); r = c.execute(sql, a).fetchone(); c.close(); return r


def test_upload_stores_files_metadata_and_prefers_exif(client):
    r = up(client, date_created="2026-09-05T20:04:02-07:00", location_lat="1.5", location_lon="2.5").json()
    assert r["status"] == "success" and r["duplicate"] is False and r["width"] == 1600
    pm = row(client, "SELECT * FROM photo_metadata WHERE id = ?", r["photo_id"])
    assert pm["taken_at"] == "2026-09-06T03:04:02Z"                    # EXIF time + offset, converted to UTC
    assert pm["camera_make"] == "Apple" and pm["source_app"] == "camera" and pm["place_id"] == 7
    assert (pm["latitude"], pm["longitude"]) == (1.5, 2.5)             # fields given by the Shortcut win for GPS
    pf = row(client, "SELECT * FROM photo_files WHERE photo_id = ?", r["photo_id"])
    assert pf["path"].startswith("2026/09/") and pf["thumb_path"].startswith("thumbs/2026/09/")
    assert (client.photos / pf["path"]).is_file() and (client.photos / pf["thumb_path"]).is_file()
    assert len(Image.open(client.photos / pf["path"]).getexif()) == 0


def test_gps_falls_back_to_exif_when_the_shortcut_sends_none(client):
    r = up(client, location_lat="", location_lon="").json()
    pm = row(client, "SELECT latitude, longitude FROM photo_metadata WHERE id = ?", r["photo_id"])
    assert round(pm["latitude"], 3) == 47.609 and round(pm["longitude"], 3) == -122.339


def test_re_uploading_is_idempotent(client):
    first = up(client).json()
    again = up(client).json()
    assert again == {"status": "success", "photo_id": first["photo_id"], "duplicate": True}
    assert row(client, "SELECT COUNT(*) c FROM photo_files")["c"] == 1 and len(list(client.photos.rglob("*.jpg"))) == 2


def test_attaches_an_image_to_a_metadata_only_row(client):
    c = client.get_conn()
    c.execute("INSERT INTO photo_metadata (file_path, taken_at, is_screenshot, is_screen_recording, is_favourite) "
              "VALUES ('/var/mobile/IMG_0001.JPG', '2026-09-06T03:04:02Z', 0, 0, 0)"); c.commit(); c.close()
    r = up(client).json()
    assert r["status"] == "success" and row(client, "SELECT COUNT(*) c FROM photo_metadata")["c"] == 1
    assert row(client, "SELECT path FROM photo_files WHERE photo_id = ?", r["photo_id"])["path"]


def test_identical_bytes_for_another_photo_share_the_files(client):
    data = make_jpeg()
    a = up(client, data, file_path="/a.jpg").json(); b = up(client, data, file_path="/b.jpg").json()
    assert a["photo_id"] != b["photo_id"] and b["duplicate"] is True
    assert row(client, "SELECT COUNT(*) c FROM photo_files")["c"] == 2 and len(list(client.photos.rglob("*.jpg"))) == 2


def test_undecodable_image_becomes_a_tombstone_so_the_backfill_moves_on(client):
    r = up(client, b"\x00\x00\x00\x18ftypheic" + b"\x00" * 64).json()
    assert r["status"] == "skipped" and r["reason"] == "undecodable"
    pf = row(client, "SELECT * FROM photo_files WHERE photo_id = ?", r["photo_id"])
    assert pf["deleted_at"] and pf["path"] is None and pf["note"].startswith("undecodable")
    assert not list(client.photos.rglob("*.jpg"))
    assert up(client, b"\x00\x00\x00\x18ftypheic" + b"\x00" * 64).json()["duplicate"] is True     # not retried


def test_validation_and_unmounted_storage(client):
    assert client.post("/upload/photos/file", files={"file": ("p.jpg", b"", "image/jpeg")}).status_code == 400
    with patch.object(cfg, "PHOTO_MAX_UPLOAD_BYTES", 100):
        assert up(client).status_code == 413
    with patch.object(cfg, "PHOTOS_REQUIRE_MOUNT", True):                # tmp dir is not a mount point
        assert up(client).status_code == 503
    assert row(client, "SELECT COUNT(*) c FROM photo_metadata")["c"] == 0


# ---- hide / delete -----------------------------------------------------------------------------------------------------

def test_hide_is_reversible_and_delete_removes_files_but_keeps_a_tombstone(client):
    pid = up(client).json()["photo_id"]
    assert client.post(f"/upload/photos/{pid}/hide", json={"hidden": True}).status_code == 200
    assert row(client, "SELECT hidden FROM photo_files WHERE photo_id = ?", pid)["hidden"] == 1
    client.post(f"/upload/photos/{pid}/hide", json={"hidden": False})
    assert row(client, "SELECT hidden FROM photo_files WHERE photo_id = ?", pid)["hidden"] == 0

    assert client.delete(f"/upload/photos/{pid}").status_code == 200
    pf = row(client, "SELECT * FROM photo_files WHERE photo_id = ?", pid)
    assert pf["deleted_at"] and pf["path"] is None and pf["sha256"]
    assert not list(client.photos.rglob("*.jpg"))
    assert client.post(f"/upload/photos/{pid}/hide", json={"hidden": True}).status_code == 404   # nothing left to hide
    assert up(client).json()["duplicate"] is True                         # the same photo is never stored again


def test_deleting_one_of_two_photos_sharing_content_keeps_the_files(client):
    data = make_jpeg()
    a = up(client, data, file_path="/a.jpg").json()["photo_id"]; up(client, data, file_path="/b.jpg")
    client.delete(f"/upload/photos/{a}")
    assert len(list(client.photos.rglob("*.jpg"))) == 2                    # still used by the other photo


def test_deleting_a_metadata_only_photo_creates_a_tombstone_and_unknown_ids_404(client):
    c = client.get_conn()
    c.execute("INSERT INTO photo_metadata (id, file_path, taken_at, is_screenshot, is_screen_recording, is_favourite) "
              "VALUES (5, '/x.jpg', '2026-09-06T03:04:02Z', 0, 0, 0)"); c.commit(); c.close()
    assert client.delete("/upload/photos/5").status_code == 200
    assert row(client, "SELECT deleted_at FROM photo_files WHERE photo_id = 5")["deleted_at"]
    assert client.delete("/upload/photos/999").status_code == 404 and client.get("/upload/photos/999").status_code == 404
    info = client.get("/upload/photos/5").json()
    assert info["has_file"] == 0 and info["deleted_at"]


# ---- cursor for files ---------------------------------------------------------------------------------------------------

def test_files_cursor_follows_stored_images_not_metadata(client):
    c = client.get_conn()
    c.execute("INSERT INTO photo_metadata (file_path, taken_at, is_screenshot, is_screen_recording, is_favourite) "
              "VALUES ('/meta-only.jpg', '2026-09-03T00:00:00Z', 0, 0, 0)"); c.commit(); c.close()
    meta = client.get("/upload/photos/cursor").json()
    files = client.get("/upload/photos/cursor?kind=files").json()
    assert meta["stored"] == 1 and files["stored"] == 0 and files["newest_taken_at"] is None     # no images yet
    up(client)                                                            # taken 2026-09-06T03:04:02Z
    files = client.get("/upload/photos/cursor?kind=files").json()
    assert files["stored"] == 1 and files["newest_taken_at"] == "2026-09-06T03:04:02Z"
    assert files["since"] == "2026-09-06T03:03:02Z"                       # old newest: resume a minute back (catch-up)
    assert client.get("/upload/photos/cursor?kind=bogus").status_code == 422


def test_tombstones_count_for_the_cursor_so_one_bad_photo_cannot_block_it(client):
    up(client, b"\x00\x00\x00\x18ftypheic" + b"\x00" * 64)
    files = client.get("/upload/photos/cursor?kind=files").json()
    assert files["stored"] == 1 and files["newest_taken_at"] is not None


# ---- cursor start floor -------------------------------------------------------------------------------------------------

def test_start_floor_skips_ahead_but_never_goes_backwards(client):
    up(client)                                                               # stored image taken 2026-09-06T03:04:02Z
    plain = client.get("/upload/photos/cursor?kind=files").json()["since"]
    assert client.get("/upload/photos/cursor?kind=files&start=2026-06-11").json()["since"] == plain      # earlier: ignored
    assert client.get("/upload/photos/cursor?kind=files&start=2026-10-01").json()["since"] == "2026-10-01T00:00:00Z"
    assert client.get("/upload/photos/cursor?kind=files&start=2026-10-01T10:30:00%2B10:00").json()["since"] == "2026-10-01T00:30:00Z"


def test_start_trip_means_the_trip_start_date_and_applies_to_an_empty_table(client):
    with patch("upload.photos.router._period_start", return_value=datetime(2026, 6, 11, tzinfo=timezone.utc)):
        files = client.get("/upload/photos/cursor?kind=files&start=trip").json()
    assert files["since"] == "2026-06-11T00:00:00Z" and files["stored"] == 0      # beats the 60-day-earlier fallback


def test_start_skips_pre_trip_files_that_were_already_uploaded(client):
    up(client, make_jpeg(exif=False), file_path="/old.jpg", date_created="2026-04-13T10:00:00+10:00")   # pre-trip, with an image
    assert client.get("/upload/photos/cursor?kind=files").json()["newest_taken_at"] == "2026-04-13T00:00:00Z"
    with patch("upload.photos.router._period_start", return_value=datetime(2026, 6, 11, tzinfo=timezone.utc)):
        since = client.get("/upload/photos/cursor?kind=files&start=trip").json()["since"]
    assert since == "2026-06-11T00:00:00Z"        # not April: the backfill resumes at the trip, whatever was uploaded before


def test_invalid_start_is_rejected(client):
    assert client.get("/upload/photos/cursor?start=sometime").status_code == 422


# ---- photos that arrive without usable dates ---------------------------------------------------------------------------

def test_an_existing_metadata_row_supplies_the_timestamp_when_the_upload_has_none(client):
    c = client.get_conn()
    c.execute("INSERT INTO photo_metadata (file_path, taken_at, is_screenshot, is_screen_recording, is_favourite) "
              "VALUES ('IMG_0100.jpeg', '2026-06-11T12:10:59Z', 0, 0, 0)"); c.commit(); c.close()
    # no EXIF in the image and no date_created field: exactly the photo that used to be skipped and lost
    resp = client.post("/upload/photos/file", files={"file": ("p.jpg", make_jpeg(exif=False), "image/jpeg")},
                       data={"file_path": "IMG_0100.jpeg", "filename": "IMG_0100"})
    assert resp.status_code == 200 and resp.json()["status"] == "success"
    pf = row(client, "SELECT path FROM photo_files WHERE photo_id = ?", resp.json()["photo_id"])
    assert pf["path"].startswith("2026/06/") and (client.photos / pf["path"]).is_file()


def test_a_new_photo_with_no_timestamp_anywhere_fails_loudly_instead_of_being_skipped(client):
    resp = client.post("/upload/photos/file", files={"file": ("p.jpg", make_jpeg(exif=False), "image/jpeg")},
                       data={"file_path": "new.jpeg"})
    assert resp.status_code == 422 and "No timestamp" in resp.json()["detail"]
    assert row(client, "SELECT COUNT(*) c FROM photo_files")["c"] == 0 and not list(client.photos.rglob("*.jpg"))


def test_cursor_from_forces_an_exact_resume_point_for_repairs(client):
    up(client)
    assert client.get("/upload/photos/cursor?kind=files&start=trip&from=2026-06-11T12:00:00Z").json()["since"] == "2026-06-11T12:00:00Z"
    assert client.get("/upload/photos/cursor?kind=files&from=bogus").status_code == 422


# ---- date_created in Shortcuts' own text format ------------------------------------------------------------------------

@pytest.fixture
def tz_db(tmp_path):
    path = tmp_path / "tz.db"
    c = sqlite3.connect(path)
    c.execute("CREATE TABLE transition_timezone (transitioned_at TEXT, to_tz TEXT)")
    c.execute("INSERT INTO transition_timezone VALUES ('2026-06-11T00:00:00Z', 'America/New_York')")
    c.commit(); c.close()

    def get_conn(*a, **k):
        conn = sqlite3.connect(path); conn.row_factory = sqlite3.Row; return conn

    with patch.object(photos_router, "get_conn", get_conn):
        yield


def test_shortcuts_date_text_is_read_in_the_timezone_of_the_trip(tz_db):
    # 05:19 on 21 Jul in New York (EDT, UTC-4) is 09:19 UTC
    assert photos_router._parse_date_field("21 Jul 2026 at 05:19") == "2026-07-21T09:19:00Z"
    assert photos_router._parse_date_field("21 July 2026 at 05:19:30") == "2026-07-21T09:19:30Z"


def test_iso_dates_with_and_without_an_offset(tz_db):
    assert photos_router._parse_date_field("2026-07-21T05:19:00+01:00") == "2026-07-21T04:19:00Z"
    assert photos_router._parse_date_field("2026-07-21T09:19:00Z") == "2026-07-21T09:19:00Z"
    assert photos_router._parse_date_field("2026-07-21T05:19:00") == "2026-07-21T09:19:00Z"   # no offset: trip local time


def test_unreadable_date_text_is_still_rejected(tz_db):
    assert photos_router._parse_date_field("yesterday-ish") is None
    assert photos_router._parse_date_field("") is None
