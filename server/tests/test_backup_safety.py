"""The external-drive marker check and the backup quick_check."""
import sqlite3
from pathlib import Path
from unittest.mock import patch

import pytest

import backup_safety as bs


def test_sentinel_present_passes(tmp_path):
    (tmp_path / bs.SENTINEL_NAME).write_text("")
    assert bs.require_sentinel(tmp_path) == tmp_path


def test_sentinel_missing_refuses(tmp_path):
    with pytest.raises(bs.StorageUnavailable):
        bs.require_sentinel(tmp_path)


def test_sentinel_as_directory_does_not_count(tmp_path):
    (tmp_path / bs.SENTINEL_NAME).mkdir()
    with pytest.raises(bs.StorageUnavailable):
        bs.require_sentinel(tmp_path)


def _db(path: Path):
    c = sqlite3.connect(path)
    c.execute("CREATE TABLE t(a)")
    c.executemany("INSERT INTO t VALUES (?)", [(i,) for i in range(500)])
    c.commit()
    c.close()


def test_quick_check_ok(tmp_path):
    _db(tmp_path / "ok.db")
    bs.quick_check(tmp_path / "ok.db")


def test_quick_check_rejects_garbage_file(tmp_path):
    p = tmp_path / "bad.db"
    p.write_bytes(b"this is not a database" * 100)
    with pytest.raises(RuntimeError):
        bs.quick_check(p)


def test_quick_check_rejects_damaged_database(tmp_path):
    p = tmp_path / "dmg.db"
    _db(p)
    raw = bytearray(p.read_bytes())
    page = int.from_bytes(raw[16:18], "big") or 65536
    raw[page:page + 8] = b"\x99" * 8   # wreck the table b-tree page header (page 2)
    p.write_bytes(bytes(raw))
    with pytest.raises(RuntimeError):
        bs.quick_check(p)


# --- flows refuse to run on an unmounted drive ---

def test_local_backup_flow_refuses_without_sentinel(tmp_path):
    from scheduled_tasks import backup_db
    with patch.object(backup_db, "DATABASE_BACKUP_DIR", tmp_path / "backups" / "db"), \
         patch.object(backup_db, "create_db_snapshot") as snap:
        with pytest.raises(bs.StorageUnavailable):
            backup_db.backup_db_flow.fn()
    snap.assert_not_called()


def test_cloudflare_flow_refuses_when_key_is_a_directory(tmp_path):
    from scheduled_tasks import cloudflare_db_backup as cf
    (tmp_path / "key").mkdir()   # what Docker makes of a missing single-file mount
    with patch.object(cf, "get_run_logger"), patch.object(cf.settings, "age_key_path", str(tmp_path / "key")), \
         patch.object(cf, "_snapshot_db") as snap:
        with pytest.raises(RuntimeError, match="Backup key"):
            cf.cloudflare_backup_db_flow.fn()
    snap.assert_not_called()


def test_cloudflare_flow_stops_on_damaged_snapshot(tmp_path):
    from scheduled_tasks import cloudflare_db_backup as cf
    key = tmp_path / "key"
    key.write_text("x")

    def bad_snapshot(dest):
        Path(dest).write_bytes(b"garbage" * 200)

    with patch.object(cf, "get_run_logger"), patch.object(cf.settings, "age_key_path", str(key)), \
         patch.object(cf, "_snapshot_db", side_effect=bad_snapshot), \
         patch.object(cf.tempfile, "TemporaryDirectory", lambda dir=None: __import__("tempfile").TemporaryDirectory(dir=tmp_path)), \
         patch.object(cf, "_compress") as comp:
        with pytest.raises(RuntimeError):
            cf.cloudflare_backup_db_flow.fn()
    comp.assert_not_called()
