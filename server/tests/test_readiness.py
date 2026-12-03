"""Tests for metadata/readiness.py (host report + DB/HDD/disk readiness)."""

import json
import sqlite3
from datetime import datetime, timezone
from unittest.mock import patch

import metadata.readiness as r


def _report(tmp_path, age=60, status="ok", storage=False, now=1_000_000.0):
    gen = datetime.fromtimestamp(now - age, tz=timezone.utc).isoformat(timespec="seconds")
    f = tmp_path / "host_report.json"
    f.write_text(json.dumps({"generated_at": gen, "status": status, "storage_trouble": storage}))
    return f, now


def test_report_fresh_ok(tmp_path):
    f, now = _report(tmp_path)
    out = r.read_host_report(f, now=now)
    assert out["state"] == "ok" and out["age_seconds"] == 60


def test_report_passes_through_warn_and_critical(tmp_path):
    for status in ("warn", "critical"):
        f, now = _report(tmp_path, status=status)
        assert r.read_host_report(f, now=now)["state"] == status


def test_report_stale_overrides_status(tmp_path):
    f, now = _report(tmp_path, age=3000, status="ok")
    assert r.read_host_report(f, now=now, stale_after=2700)["state"] == "stale"


def test_report_missing_and_garbage(tmp_path):
    assert r.read_host_report(tmp_path / "nope.json")["state"] == "missing"
    bad = tmp_path / "bad.json"
    bad.write_text("not json{")
    assert r.read_host_report(bad)["state"] == "unreadable"
    nokey = tmp_path / "nokey.json"
    nokey.write_text("{}")
    assert r.read_host_report(nokey)["state"] == "unreadable"


def test_db_write_ok_and_no_rows_changed(tmp_path):
    db = tmp_path / "t.db"
    conn = sqlite3.connect(db)
    conn.execute("CREATE TABLE t (x)")
    conn.execute("INSERT INTO t VALUES (1)")
    conn.commit()
    conn.close()
    assert r.check_db_write(db)["ok"] is True
    assert sqlite3.connect(db).execute("SELECT count(*) FROM t").fetchone()[0] == 1


def test_db_write_fails_when_locked(tmp_path):
    db = tmp_path / "t.db"
    holder = sqlite3.connect(db)
    holder.execute("BEGIN IMMEDIATE")
    with patch.object(r.sqlite3, "connect", lambda p, timeout: sqlite3.connect(p, timeout=0.1)):
        assert r.check_db_write(db)["ok"] is False
    holder.close()


def test_db_write_fails_when_path_unusable(tmp_path):
    assert r.check_db_write(tmp_path / "no" / "such" / "t.db")["ok"] is False


def test_disk_free_threshold(tmp_path):
    assert r.check_disk_free(tmp_path, min_free_mb=1)["ok"] is True
    assert r.check_disk_free(tmp_path, min_free_mb=10**9)["ok"] is False
    assert r.check_disk_free(tmp_path / "missing")["ok"] is False


def _ready(host_state="ok", storage=False, db=True, hdd=True, disk=True):
    host = {"state": host_state, "age_seconds": 1, "report": {"storage_trouble": storage}}
    with patch.object(r, "read_host_report", return_value=host), \
         patch.object(r, "check_db_write", return_value={"ok": db}), \
         patch.object(r, "check_hdd_mounted", return_value={"ok": hdd}), \
         patch.object(r, "check_disk_free", return_value={"ok": disk}):
        return r.get_readiness()


def test_readiness_all_good():
    out = _ready()
    assert out["ready"] is True and out["reasons"] == [] and out["storage_trouble"] is False


def test_readiness_reasons():
    out = _ready(db=False, hdd=False, disk=False, host_state="critical", storage=True)
    assert out["ready"] is False
    assert out["reasons"] == ["db_write_failed", "hdd_not_mounted", "disk_low", "host_report_critical"]
    assert out["storage_trouble"] is True


def test_readiness_flags_untrusted_host_report():
    for state in ("missing", "stale", "unreadable"):
        assert _ready(host_state=state)["reasons"] == [f"host_report_{state}"]


def test_warn_report_does_not_make_unready():
    assert _ready(host_state="warn")["ready"] is True
