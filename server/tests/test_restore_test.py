"""The monthly restore test: picks the newest backup, refuses stale ones, and fails loudly on bad restores."""
import sqlite3
import subprocess
from datetime import datetime, timezone, timedelta
from pathlib import Path
from unittest.mock import patch

import pytest

from scheduled_tasks import restore_test as rt

NOW = datetime(2026, 12, 5, tzinfo=timezone.utc)


# --- choosing the backup ---

def test_pick_newest_by_date_ignores_other_files():
    listing = """
      100 travelnet-backup/2026-11-02.db.zst.age
      200 travelnet-backup/2026-11-23.db.zst.age
      300 travelnet-backup/2026-11-09.db.zst.age
      999 travelnet-backup/2026-11-30.db.age
      999 other/readme.txt
    """
    name, size, day = rt.pick_newest(listing)
    assert name == "travelnet-backup/2026-11-23.db.zst.age"
    assert size == 200 and day.date().isoformat() == "2026-11-23"


def test_pick_newest_with_nothing_usable_raises():
    with pytest.raises(RuntimeError, match="No .db.zst.age"):
        rt.pick_newest("  5 notes.txt\n")


def test_stale_backup_is_rejected():
    assert rt.check_age(NOW - timedelta(days=7), NOW) == 7
    with pytest.raises(RuntimeError, match="stopped"):
        rt.check_age(NOW - timedelta(days=11), NOW)


# --- the full dry run, with the three external tools faked ---

def _make_db(path: Path, rows: int):
    c = sqlite3.connect(path)
    c.execute("CREATE TABLE location(id INTEGER)")
    c.executemany("INSERT INTO location VALUES (?)", [(i,) for i in range(rows)])
    c.commit()
    c.close()


class FakeTools:
    """Stands in for rclone / age / zstd. `restored_rows` is what the 'backup' contains."""
    def __init__(self, tmp: Path, restored_rows=500, corrupt=False, size_lie=False, listing=None):
        self.tmp, self.rows, self.corrupt, self.size_lie = tmp, restored_rows, corrupt, size_lie
        self.listing = listing if listing is not None else "  1000 travelnet-backup/2026-12-01.db.zst.age\n"

    def __call__(self, cmd, timeout=120):
        cmd = [c for c in cmd if c not in ("nice", "-n", "19")]
        tool = cmd[0]
        if tool == "rclone" and cmd[1] == "ls":
            return subprocess.CompletedProcess(cmd, 0, stdout=self.listing, stderr="")
        if tool == "rclone" and cmd[1] == "copy":
            dest = Path(cmd[3]) / Path(cmd[2]).name
            dest.write_bytes(b"x" * (999 if self.size_lie else 1000))
        elif tool == "age":
            Path(cmd[cmd.index("-o") + 1]).write_bytes(b"zst")
        elif tool == "zstd":
            out = Path(cmd[cmd.index("-o") + 1])
            if self.corrupt:
                out.write_bytes(b"not a database" * 200)
            else:
                _make_db(out, self.rows)
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")


@pytest.fixture
def env(tmp_path):
    live = tmp_path / "live.db"
    _make_db(live, 500)
    work = tmp_path / "work"
    work.mkdir()
    key = tmp_path / "key"
    key.write_text("k")
    with patch.object(rt, "get_run_logger"), \
         patch.object(rt, "check_age", lambda d, *a, **k: 4):
        yield live, work, key, tmp_path


def _go(env, tools):
    live, work, key, _ = env
    with patch.object(rt, "_run", tools):
        return rt.run_restore_test(work, str(key), live)


def test_good_backup_passes_and_reports(env):
    out = _go(env, FakeTools(env[3]))
    assert out["backup"].endswith("2026-12-01.db.zst.age")
    assert out["rows"] == 500 and out["tables"] == 1 and out["backup_age_days"] == 4



def test_corrupt_database_fails(env):
    with pytest.raises(RuntimeError, match="integrity_check"):
        _go(env, FakeTools(env[3], corrupt=True))


def test_backup_far_smaller_than_live_fails(env):
    with pytest.raises(RuntimeError, match="incomplete"):
        _go(env, FakeTools(env[3], restored_rows=100))


def test_tables_created_after_the_backup_are_reported_not_failed(env):
    live = env[0]
    c = sqlite3.connect(live)
    c.execute("CREATE TABLE journal_entries(id INTEGER)")
    c.execute("INSERT INTO journal_entries VALUES (1)")
    c.commit()
    c.close()
    with patch.object(rt, "MIN_TABLE_COVERAGE", 0.5):     # this toy database has only two tables
        out = _go(env, FakeTools(env[3]))
    assert out["tables_added_since_backup"] == ["journal_entries"]


def test_check_counts_realistic_case_from_the_first_real_run():
    backup = {f"t{i}": 1000 for i in range(60)}
    live = {**{k: v + 50 for k, v in backup.items()},
            "journal_draft_edits": 4, "journal_entries": 21, "photo_files": 761}
    assert rt.check_counts(backup, live) == ["journal_draft_edits", "journal_entries", "photo_files"]


def test_backup_with_most_live_tables_missing_fails(env):
    live = env[0]
    c = sqlite3.connect(live)
    for n in ("a", "b", "c", "d"):
        c.execute(f"CREATE TABLE {n}(id INTEGER)")
    c.commit()
    c.close()
    with pytest.raises(RuntimeError, match="only 1 of the 5"):
        _go(env, FakeTools(env[3]))


def test_download_size_mismatch_fails(env):
    with pytest.raises(RuntimeError, match="size differs"):
        _go(env, FakeTools(env[3], size_lie=True))


def test_missing_key_fails_before_touching_r2(env):
    live, work, key, _ = env
    key.unlink()
    key.mkdir()
    with patch.object(rt, "_run") as run:
        with pytest.raises(RuntimeError, match="Backup key"):
            rt.run_restore_test(work, str(key), live)
    run.assert_not_called()


def test_not_enough_disk_fails(env):
    with patch.object(rt.shutil, "disk_usage") as du:
        du.return_value.free = 10
        with pytest.raises(RuntimeError, match="free space"):
            _go(env, FakeTools(env[3]))


def test_flow_is_scheduled_monthly_and_registered():
    from config.schedules import SCHEDULE_CONFIGS
    assert SCHEDULE_CONFIGS["restore-test"][0] == "0 4 5 * *"
