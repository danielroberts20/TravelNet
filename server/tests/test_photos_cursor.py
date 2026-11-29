"""GET /upload/photos/cursor: the server-owned resume point for the Photos shortcut."""
import sqlite3
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import config.general as cfg
from auth import require_upload_token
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
    app.dependency_overrides[require_upload_token] = lambda: None
    with patch.object(photos_router, "get_conn", get_conn):
        c = TestClient(app); c.get_conn = get_conn
        yield c


def add(client, path, taken_at):
    c = client.get_conn()
    c.execute("INSERT INTO photo_metadata (file_path, taken_at, is_screenshot, is_screen_recording, is_favourite) "
              "VALUES (?,?,0,0,0)", (path, taken_at)); c.commit(); c.close()


def test_cursor_is_newest_stored_photo_minus_one_day(client):
    add(client, "a", "2026-08-30T10:00:00Z"); add(client, "b", "2026-08-31T21:13:00Z"); add(client, "c", "2026-08-12T00:00:00Z")
    r = client.get("/upload/photos/cursor").json()
    assert r == {"since": "2026-08-30T21:13:00Z", "newest_taken_at": "2026-08-31T21:13:00Z", "stored": 3}


def test_cursor_does_not_depend_on_any_phone_side_state_and_advances_with_uploads(client):
    add(client, "a", "2026-09-01T00:00:00Z")
    first = client.get("/upload/photos/cursor").json()["since"]
    add(client, "b", "2026-09-05T00:00:00Z")
    assert client.get("/upload/photos/cursor").json()["since"] > first        # moves forward as photos arrive


def test_empty_table_falls_back_to_before_the_trip_start(client):
    with patch.object(cfg, "TRAVEL_START_DATE", datetime(2026, 6, 11)):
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
    assert out == {"status": "success", "received": 1, "queued": 1}
