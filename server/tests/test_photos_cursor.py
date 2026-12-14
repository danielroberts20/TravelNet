"""GET /upload/photos/cursor: the server-owned resume point for the Photos shortcut."""
import sqlite3
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import config.general as cfg
from auth import require_phone_token, require_trevor_token, require_upload_token
from database.photos.table import PhotoMetadataTable
from upload.photos import router as photos_router

TS = "%Y-%m-%dT%H:%M:%SZ"


@pytest.fixture
def client(tmp_path):
    path = tmp_path / "t.db"
    c = sqlite3.connect(path); c.execute("CREATE TABLE places (id INTEGER PRIMARY KEY)"); c.commit(); c.close()

    def get_conn(*a, **k):
        c = sqlite3.connect(path); c.row_factory = sqlite3.Row; return c

    with patch("database.photos.table.get_conn", get_conn):
        PhotoMetadataTable().init()
    app = FastAPI()
    app.include_router(photos_router.router, prefix="/upload/photos")
    for guard in (require_upload_token, require_phone_token, require_trevor_token):
        app.dependency_overrides[guard] = lambda: None
    with patch.object(photos_router, "get_conn", get_conn):
        c = TestClient(app); c.get_conn = get_conn
        yield c


def add(client, path, taken_at):
    c = client.get_conn()
    c.execute("INSERT INTO photo_metadata (file_path, taken_at, is_screenshot, is_screen_recording, is_favourite) "
              "VALUES (?,?,0,0,0)", (path, taken_at)); c.commit(); c.close()


def test_recent_newest_photo_keeps_a_one_day_overlap_for_late_syncs(client):
    now = datetime.now(timezone.utc)
    newest = (now - timedelta(hours=5)).replace(microsecond=0)
    add(client, "a", (now - timedelta(days=2)).strftime(TS)); add(client, "b", newest.strftime(TS))
    r = client.get("/upload/photos/cursor").json()
    assert r["since"] == (newest - timedelta(days=1)).strftime(TS)
    assert r["newest_taken_at"] == newest.strftime(TS) and r["stored"] == 2


def test_catching_up_an_old_backlog_resumes_almost_exactly_where_it_stopped(client):
    add(client, "a", "2026-08-30T10:00:00Z"); add(client, "b", "2026-08-31T21:13:00Z"); add(client, "c", "2026-08-12T00:00:00Z")
    r = client.get("/upload/photos/cursor").json()
    assert r == {"since": "2026-08-31T21:12:00Z", "newest_taken_at": "2026-08-31T21:13:00Z", "stored": 3}


def test_cursor_advances_with_uploads_whatever_the_phone_holds(client):
    add(client, "a", "2026-09-01T00:00:00Z")
    first = client.get("/upload/photos/cursor").json()["since"]
    add(client, "b", "2026-09-05T00:00:00Z")
    assert client.get("/upload/photos/cursor").json()["since"] > first        # moves forward as photos arrive


def test_empty_table_falls_back_to_before_the_trip_start(client):
    with patch("upload.photos.router._period_start", return_value=datetime(2026, 6, 11, tzinfo=timezone.utc)):
        r = client.get("/upload/photos/cursor").json()
    assert r["since"] == "2026-04-12T00:00:00Z" and r["stored"] == 0 and r["newest_taken_at"] is None


def test_future_dated_photos_cannot_push_the_cursor_ahead_of_now(client):
    future = (datetime.now(timezone.utc) + timedelta(days=400)).strftime(TS)
    add(client, "a", future)
    since = datetime.strptime(client.get("/upload/photos/cursor").json()["since"], TS).replace(tzinfo=timezone.utc)
    assert since <= datetime.now(timezone.utc)


def test_upload_response_reports_received_and_queued():
    import asyncio, json
    from unittest.mock import AsyncMock, MagicMock
    req = MagicMock(); req.json = AsyncMock(return_value={"photos": json.dumps([
        {"file_path": "a.jpg", "date_created": "2026-09-01T10:00:00+10:00"}])})
    tasks = MagicMock()
    out = asyncio.run(photos_router.upload_photos(req, tasks))
    assert out == {"status": "success", "received": 1, "queued": 1, "invalid": 0}


# ---- tolerant parsing of the Shortcut's `photos` value ----------------------------------------------------------------

import asyncio
import json as _json
from unittest.mock import AsyncMock, MagicMock
from fastapi import HTTPException

ONE = '{"file_path": "a.jpg", "date_created": "2026-09-01T10:00:00+10:00"}'
TWO = '{"file_path": "b.jpg", "date_created": "2026-09-01T11:00:00+10:00"}'


@pytest.mark.parametrize("raw,expected", [
    (f"[{ONE},{TWO}]", 2),                      # the contract: a proper JSON list
    (f"{ONE},{TWO}", 2),                        # brackets missing (what produced the 500)
    (ONE, 1),                                   # a single photo with no brackets
    (f"{ONE}{TWO}", 2),                         # objects run together
    (f"{ONE}\n,\n{TWO}\n", 2),                  # stray whitespace and separators
    (f"{ONE};{TWO}", 2),                        # Combine Text with a ";" separator (seen in production)
    (f"{ONE} | {TWO}\n;\n{ONE}", 3),            # any other separator
    (f"[{ONE};{TWO}]", 2),                      # brackets present but the wrong separator
    ([{"file_path": "a.jpg"}], 1),              # already parsed
])
def test_parse_photos_accepts_every_plausible_shape(raw, expected):
    assert len(photos_router.parse_photos(raw)) == expected


@pytest.mark.parametrize("raw", ["", "   ", "not json at all", '{"file_path": "a.jpg"', f'{ONE};{{"file_path": "b.jpg"'])
def test_parse_photos_rejects_garbage_with_a_clear_message(raw):
    with pytest.raises(ValueError):
        photos_router.parse_photos(raw)


def _call(body):
    req = MagicMock(); req.json = AsyncMock(return_value=body); tasks = MagicMock()
    return asyncio.run(photos_router.upload_photos(req, tasks)), tasks


def test_semicolon_joined_payload_like_the_one_that_failed_in_production():
    real = ('{"filename":"IMG_1","album":"","is_favourite":"No","width":"3024"};'
            '{"height":"4032","camera_make":"Apple","file_path":"b.jpg","date_created":"2026-09-01T10:00:00+10:00"}')
    out, tasks = _call({"photos": real})
    assert out["received"] == 2 and out["status"] == "success"


def test_bracketless_payload_now_succeeds_instead_of_a_500():
    out, tasks = _call({"photos": f"{ONE},{TWO}"})
    assert out == {"status": "success", "received": 2, "queued": 2, "invalid": 0}
    assert len(tasks.add_task.call_args.args[1]) == 2


def test_unparseable_payload_is_a_400_with_a_hint():
    with pytest.raises(HTTPException) as e:
        _call({"photos": "garbage"})
    assert e.value.status_code == 400 and "Could not read the photo list" in e.value.detail
    with pytest.raises(HTTPException) as e:
        _call({"nope": 1})
    assert e.value.status_code == 400


def test_blank_numbers_and_flags_from_shortcuts_are_tolerated_and_bad_entries_skipped():
    good = _json.dumps({"file_path": "a.jpg", "width": "", "location_lat": "", "location_lon": "", "is_favourite": "false",
                        "date_created": "2026-09-01T10:00:00+10:00"})
    bad = _json.dumps({"file_path": "b.jpg", "width": "abc"})
    out, tasks = _call({"photos": f"[{good},{bad}]"})
    assert out == {"status": "success", "received": 2, "queued": 1, "invalid": 1}
    item = tasks.add_task.call_args.args[1][0]
    assert item.width is None and item.location_lat is None and item.is_favourite is False
    with pytest.raises(HTTPException):
        _call({"photos": f"[{bad}]"})                       # nothing valid at all: 400
