import sqlite3

import pytest

from scheduled_tasks import refresh_trevor_replica as rr


def make_db(path, rows=3, wal=True):
    c = sqlite3.connect(path)
    if wal:
        c.execute("PRAGMA journal_mode=WAL")
    c.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
    c.executemany("INSERT INTO t (v) VALUES (?)", [(str(i),) for i in range(rows)])
    c.commit()
    return c


def test_replica_is_a_consistent_copy_in_rollback_mode(tmp_path):
    live = make_db(tmp_path / "live.db")
    live.execute("INSERT INTO t (v) VALUES ('written but not checkpointed')")
    live.commit()
    out = rr.refresh_replica(tmp_path / "live.db", tmp_path / "replica" / "r.db")
    assert out["tables"] == 1
    r = sqlite3.connect(tmp_path / "replica" / "r.db")
    assert r.execute("SELECT COUNT(*) FROM t").fetchone()[0] == 4          # includes the WAL-only write
    assert r.execute("PRAGMA journal_mode").fetchone()[0] == "delete"
    assert not (tmp_path / "replica" / "r.db-wal").exists()
    assert not (tmp_path / "replica" / "r.db.tmp").exists()


def test_refresh_replaces_the_previous_copy(tmp_path):
    live = make_db(tmp_path / "live.db", rows=1)
    rr.refresh_replica(tmp_path / "live.db", tmp_path / "r.db")
    live.execute("INSERT INTO t (v) VALUES ('new')")
    live.commit()
    rr.refresh_replica(tmp_path / "live.db", tmp_path / "r.db")
    assert sqlite3.connect(tmp_path / "r.db").execute("SELECT COUNT(*) FROM t").fetchone()[0] == 2


def test_a_failed_copy_leaves_the_old_replica_untouched(tmp_path):
    make_db(tmp_path / "live.db", rows=2)
    rr.refresh_replica(tmp_path / "live.db", tmp_path / "r.db")
    with pytest.raises(sqlite3.Error):
        rr.refresh_replica(tmp_path / "missing.db", tmp_path / "r.db")
    assert sqlite3.connect(tmp_path / "r.db").execute("SELECT COUNT(*) FROM t").fetchone()[0] == 2


def test_registered_and_scheduled():
    from pathlib import Path
    from config.schedules import SCHEDULE_CONFIGS
    src = (Path(__file__).parent.parent / "app" / "deployments.py").read_text()
    assert "from scheduled_tasks.refresh_trevor_replica import refresh_trevor_replica_flow" in src
    assert '"refresh-trevor-replica":' in src and "refresh_trevor_replica_flow," in src
    assert SCHEDULE_CONFIGS["refresh-trevor-replica"][0] == "50 6 * * *"
