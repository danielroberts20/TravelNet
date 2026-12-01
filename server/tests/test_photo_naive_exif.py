"""TN-008: an EXIF time with no offset is a wall-clock time, never UTC."""
import json
import sqlite3
from datetime import datetime, timezone, timedelta
from unittest.mock import patch

import pytest

from upload.photos import router as r
from upload.photos.router import PhotoItem, _parse_taken_at
from scripts import backfill_photo_times as bf

EXIF = {"DateTimeOriginal": "2026:04:13 12:42:26"}


def test_date_created_offset_is_used_for_naive_exif():
    item = PhotoItem(file_path="a", exif=EXIF, date_created="2026-04-13T12:42:26-04:00")
    assert _parse_taken_at(item) == "2026-04-13T16:42:26Z"


def test_exif_offset_still_wins():
    item = PhotoItem(file_path="a", exif={**EXIF, "OffsetTimeOriginal": "+01:00"}, date_created="2026-04-13T12:42:26-04:00")
    assert _parse_taken_at(item) == "2026-04-13T11:42:26Z"


def test_no_offset_anywhere_uses_the_trip_timezone():
    tz = timezone(timedelta(hours=-4))
    with patch("database.journal.timing.load_transitions", return_value=[]), \
         patch("database.journal.timing.tz_at", return_value=tz), \
         patch.object(r, "get_conn"):
        item = PhotoItem(file_path="a", exif=EXIF)
        assert _parse_taken_at(item) == "2026-04-13T16:42:26Z"


def test_date_created_with_z_means_utc_offset():
    item = PhotoItem(file_path="a", exif=EXIF, date_created="2026-04-13T12:42:26Z")
    assert _parse_taken_at(item) == "2026-04-13T12:42:26Z"


# --- backfill ---

@pytest.fixture
def conn():
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    c.execute("CREATE TABLE photo_metadata(id INTEGER PRIMARY KEY, taken_at TEXT, date_created TEXT, raw_exif TEXT)")
    rows = [
        (1, "2026-04-13T12:42:26Z", "2026-04-13T12:42:26-04:00", json.dumps(EXIF)),                      # wrong: fix
        (2, "2026-04-13T11:42:26Z", "2026-04-13T12:42:26-04:00",
         json.dumps({**EXIF, "OffsetTimeOriginal": "+01:00"})),                                             # has offset: leave
        (3, "2026-04-13T16:42:26Z", "2026-04-13T12:42:26-04:00", json.dumps(EXIF)),                       # already right
        (4, "2026-04-13T09:00:00Z", "2026-04-13T09:00:00Z", None),                                         # no exif: leave
    ]
    c.executemany("INSERT INTO photo_metadata VALUES (?,?,?,?)", rows)
    yield c
    c.close()


def test_plan_lists_only_wrong_naive_rows(conn):
    assert bf.plan(conn) == [(1, "2026-04-13T12:42:26Z", "2026-04-13T16:42:26Z")]


def test_apply_updates_only_planned_rows_and_is_idempotent(conn):
    changes = bf.plan(conn)
    assert bf.apply(conn, changes) == 1
    got = {row["id"]: row["taken_at"] for row in conn.execute("SELECT id, taken_at FROM photo_metadata")}
    assert got == {1: "2026-04-13T16:42:26Z", 2: "2026-04-13T11:42:26Z", 3: "2026-04-13T16:42:26Z", 4: "2026-04-13T09:00:00Z"}
    assert bf.plan(conn) == []


def test_main_dry_run_changes_nothing(conn, capsys):
    class Ctx:
        def __enter__(s): return conn
        def __exit__(s, *a): return False
    with patch.object(bf, "get_conn", return_value=Ctx()), patch.object(bf, "backup_db") as bk:
        bf.main([])
    bk.assert_not_called()
    assert "1 row(s) would change" in capsys.readouterr().out
    assert conn.execute("SELECT taken_at FROM photo_metadata WHERE id=1").fetchone()[0] == "2026-04-13T12:42:26Z"
