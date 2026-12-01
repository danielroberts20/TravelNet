"""Restore, API half: stage, compare, request. The API never replaces the live database."""
import json
import sqlite3
import time
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from database import admin, restore

ADMIN = {"Authorization": "Bearer admin-token"}
UPLOAD = {"Authorization": "Bearer upload-token"}


def make_db(path, **rows):
    conn = sqlite3.connect(path)
    for table, n in rows.items():
        conn.execute(f"CREATE TABLE [{table}] (id INTEGER)")
        conn.executemany(f"INSERT INTO [{table}] VALUES (?)", [(i,) for i in range(n)])
    conn.commit()
    conn.close()


@pytest.fixture
def rdir(tmp_path):
    d = tmp_path / "restore"
    d.mkdir()
    with patch.object(restore, "RESTORE_DIR", d):
        yield d


def stage(d, **rows):
    make_db(d / "staged.db", **rows)
    restore.save_meta({"filename": "b.db.zst.age", "sha256": restore.sha256_file(d / "staged.db"),
                       "staged_at": time.time()}, d)


class TestHelpers:
    def test_row_counts_is_read_only_and_leaves_no_side_files(self, tmp_path):
        make_db(tmp_path / "a.db", t=3)
        assert restore.row_counts(tmp_path / "a.db") == {"t": 3}
        assert sorted(p.name for p in tmp_path.iterdir()) == ["a.db"]

    def test_compare_warns_when_a_table_shrinks_a_lot(self):
        rows, warnings = restore.compare_counts({"loc": 40, "tx": 500}, {"loc": 1000, "tx": 500})
        assert any("loc" in w for w in warnings) and not any("tx" in w for w in warnings)
        assert rows[0] == {"table": "loc", "staged": 40, "live": 1000, "delta": -960}

    def test_compare_warns_when_a_table_is_missing_from_the_backup(self):
        _, warnings = restore.compare_counts({}, {"loc": 5})
        assert any("not in the backup" in w for w in warnings)

    def test_small_tables_do_not_warn(self):
        _, warnings = restore.compare_counts({"x": 1}, {"x": 50})
        assert warnings == []


class TestRequest:
    def test_writes_a_strict_request_file(self, rdir):
        stage(rdir, loc=5)
        out = restore.request_restore(rdir, now=1000)
        text = (rdir / "request.txt").read_text().splitlines()
        assert text == [f"sha256={out['sha256']}", "requested_at=1000"]

    def test_refuses_with_nothing_staged(self, rdir):
        with pytest.raises(restore.RestoreError, match="Nothing is staged"):
            restore.request_restore(rdir)

    def test_refuses_a_tampered_staged_file(self, rdir):
        stage(rdir, loc=5)
        with open(rdir / "staged.db", "ab") as f:
            f.write(b"x")
        with pytest.raises(restore.RestoreError, match="does not match"):
            restore.request_restore(rdir)

    def test_refuses_a_stale_staging(self, rdir):
        stage(rdir, loc=5)
        with pytest.raises(restore.RestoreError, match="stage it again"):
            restore.request_restore(rdir, now=time.time() + restore.STAGED_MAX_AGE_S + 5)

    def test_refuses_a_second_request_and_a_symlinked_staged_file(self, rdir, tmp_path):
        stage(rdir, loc=5)
        restore.request_restore(rdir)
        with pytest.raises(restore.RestoreError, match="already requested"):
            restore.request_restore(rdir)
        (rdir / "request.txt").unlink()
        real = tmp_path / "real.db"
        (rdir / "staged.db").rename(real)
        (rdir / "staged.db").symlink_to(real)
        with pytest.raises(restore.RestoreError, match="Nothing is staged"):
            restore.request_restore(rdir)

    def test_clears_an_old_status(self, rdir):
        stage(rdir, loc=5)
        (rdir / "status.json").write_text('{"state":"ok"}')
        restore.request_restore(rdir)
        assert restore.read_status(rdir) is None

    def test_cannot_discard_while_requested(self, rdir):
        stage(rdir, loc=5)
        restore.request_restore(rdir)
        with pytest.raises(restore.RestoreError):
            restore.discard_staged(rdir)


@pytest.fixture
def client(rdir, tmp_path):
    live = tmp_path / "travel.db"
    make_db(live, loc=1000)
    app = FastAPI()
    app.include_router(admin.router, prefix="/database")
    with patch("auth.settings") as s, patch.object(admin, "DB_FILE", live):
        s.admin_token, s.upload_token = "admin-token", "upload-token"
        with TestClient(app) as c:
            yield c


def test_admin_routes_reject_the_upload_token(client):
    for method, path in [("get", "/database/restore/staged"), ("post", "/database/restore/request"),
                         ("post", "/database/restore/stage?filename=x"), ("delete", "/database/restore/staged")]:
        r = getattr(client, method)(path, headers=UPLOAD, **({"json": {"confirm": "RESTORE"}} if "request" in path else {}))
        assert r.status_code == 401, path


def test_live_true_on_the_dry_run_route_is_refused(client):
    r = client.get("/database/restore/stream?filename=x&live=true", headers=UPLOAD)
    assert r.status_code == 400


def test_staged_endpoint_reports_the_comparison_and_warnings(client, rdir):
    stage(rdir, loc=10)
    d = client.get("/database/restore/staged", headers=ADMIN).json()
    assert d["staged"]["filename"] == "b.db.zst.age"
    assert d["comparison"][0]["live"] == 1000 and d["comparison"][0]["staged"] == 10
    assert d["warnings"] and d["pending"] is False


def test_request_needs_the_typed_confirmation(client, rdir):
    stage(rdir, loc=1000)
    assert client.post("/database/restore/request", json={"confirm": "yes"}, headers=ADMIN).status_code == 400
    assert not (rdir / "request.txt").exists()
    assert client.post("/database/restore/request", json={"confirm": "RESTORE"}, headers=ADMIN).status_code == 200
    assert (rdir / "request.txt").exists()


def test_status_endpoint_shows_the_hosts_result(client, rdir):
    (rdir / "status.json").write_text(json.dumps({"state": "ok", "message": "restore complete"}))
    d = client.get("/database/restore/status", headers=UPLOAD).json()
    assert d["status"]["state"] == "ok" and d["pending"] is False
