"""local_date is the capture day in the trip timezone, for new uploads and the backfill."""
import sqlite3
from datetime import datetime, timezone
from unittest.mock import patch
from zoneinfo import ZoneInfo

import pytest

from upload.photos import router as r
from scripts import backfill_photo_local_date as bf

TRANSITIONS = [
    (datetime(2030, 1, 1, tzinfo=timezone.utc), ZoneInfo("America/New_York")),
    (datetime(2030, 3, 1, tzinfo=timezone.utc), ZoneInfo("Australia/Melbourne")),
]


def test_new_upload_gets_the_local_day():
    with patch.object(r, "_trip_transitions", return_value=TRANSITIONS):
        record, _ = r._build_record(r.PhotoItem(file_path="a", date_created="2030-02-02T02:00:00Z"))
    assert record.local_date == "2030-02-01"


def test_unreadable_timezones_leave_it_empty():
    with patch.object(r, "_trip_transitions", side_effect=sqlite3.OperationalError("locked")):
        assert r._local_date("2030-02-02T02:00:00Z") is None


@pytest.fixture
def conn():
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    c.execute("CREATE TABLE photo_metadata(id INTEGER PRIMARY KEY, taken_at TEXT, local_date TEXT)")
    c.executemany("INSERT INTO photo_metadata VALUES (?,?,?)", [
        (1, "2030-02-02T02:00:00Z", None),            # evening before, New York
        (2, "2030-04-01T20:00:00Z", None),            # next morning, Melbourne
        (3, "2030-02-02T12:00:00Z", "2030-02-02"),    # already right
    ])
    yield c
    c.close()


def test_backfill_changes_only_wrong_rows_and_is_idempotent(conn):
    changes = bf.plan(conn, TRANSITIONS)
    assert changes == [(1, "2030-02-01"), (2, "2030-04-02")]
    assert bf.apply(conn, changes) == 2
    assert bf.plan(conn, TRANSITIONS) == []


class _Ctx:
    def __init__(self, conn): self.conn = conn
    def __enter__(self): return self.conn
    def __exit__(self, *a): return False


@pytest.mark.parametrize("transitions, expected", [(TRANSITIONS, "2 row(s) would change"), ([], "refusing")])
def test_dry_run_and_missing_timezones_write_nothing(conn, capsys, transitions, expected):
    with patch.object(bf, "get_conn", return_value=_Ctx(conn)), patch.object(bf, "backup_db") as backup, \
         patch.object(bf.timing, "load_transitions", return_value=transitions):
        bf.main([])
    backup.assert_not_called()
    assert expected in capsys.readouterr().out
    assert conn.execute("SELECT local_date FROM photo_metadata WHERE id=1").fetchone()[0] is None
