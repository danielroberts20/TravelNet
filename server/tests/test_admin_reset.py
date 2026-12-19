"""Table reset: admin token only, POST + confirm, a backup first, and no wipe-everything route."""
import sqlite3
from contextlib import contextmanager
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from database import admin

ADMIN = {"Authorization": "Bearer admin-token"}
UPLOAD = {"Authorization": "Bearer upload-token"}
TABLE = "workouts"


@pytest.fixture
def env(tmp_path):
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.execute(f"CREATE TABLE [{TABLE}] (id INTEGER)")
    conn.executemany(f"INSERT INTO [{TABLE}] VALUES (?)", [(1,), (2,)])
    conn.commit()

    @contextmanager
    def get_conn():
        yield conn

    backups = []

    def backup_db(prefix=None, suffix=None):
        backups.append(prefix)
        return tmp_path / "x.db"

    app = FastAPI()
    app.include_router(admin.router, prefix="/database")
    with patch("auth.settings") as s, patch.object(admin, "get_conn", get_conn), \
            patch.object(admin, "backup_db", backup_db), patch.object(admin, "RESETTABLE_TABLES", [TABLE]):
        s.admin_token = "admin-token"
        s.upload_token = "upload-token"
        with TestClient(app) as c:
            yield c, conn, backups


def rows(conn):
    return conn.execute(f"SELECT COUNT(*) FROM [{TABLE}]").fetchone()[0]


def test_upload_token_cannot_reset(env):
    c, conn, backups = env
    r = c.post("/database/reset", params={"table": TABLE, "confirm": TABLE}, headers=UPLOAD)
    assert r.status_code == 401 and rows(conn) == 2 and backups == []


def test_no_token_cannot_reset(env):
    c, conn, _ = env
    assert c.post("/database/reset", params={"table": TABLE, "confirm": TABLE}).status_code == 401
    assert rows(conn) == 2


def test_get_is_not_allowed(env):
    c, conn, _ = env
    assert c.get("/database/reset", params={"table": TABLE, "confirm": TABLE}, headers=ADMIN).status_code == 405
    assert rows(conn) == 2


def test_missing_or_wrong_confirm_is_rejected(env):
    c, conn, backups = env
    assert c.post("/database/reset", params={"table": TABLE}, headers=ADMIN).status_code == 400
    assert c.post("/database/reset", params={"table": TABLE, "confirm": "nope"}, headers=ADMIN).status_code == 400
    assert rows(conn) == 2 and backups == []


def test_table_outside_the_safelist_is_rejected(env):
    c, _, _ = env
    assert c.post("/database/reset", params={"table": "places", "confirm": "places"}, headers=ADMIN).status_code == 400


def test_reset_backs_up_first_then_clears(env):
    c, conn, backups = env
    r = c.post("/database/reset", params={"table": TABLE, "confirm": TABLE}, headers=ADMIN)
    assert r.status_code == 200 and rows(conn) == 0 and backups == ["pre_reset"]


def test_failed_backup_means_nothing_is_deleted(env):
    c, conn, _ = env
    with patch.object(admin, "backup_db", side_effect=OSError("disk full")):
        r = c.post("/database/reset", params={"table": TABLE, "confirm": TABLE}, headers=ADMIN)
    assert r.status_code == 500 and "disk full" not in r.text and rows(conn) == 2


def test_no_admin_token_configured_disables_the_route(env):
    c, conn, _ = env
    with patch("auth.settings") as s:
        s.admin_token = None
        r = c.post("/database/reset", params={"table": TABLE, "confirm": TABLE}, headers=ADMIN)
    assert r.status_code == 503 and rows(conn) == 2


def test_truncate_route_is_gone(env):
    c, _, _ = env
    assert c.post("/database/truncate-resettable", headers=ADMIN).status_code == 404


def test_log_digest_reset_takes_no_backup_and_logs_below_warning(env, caplog):
    import logging
    c, conn, backups = env
    conn.execute("CREATE TABLE log_digest (id INTEGER)")
    conn.execute("INSERT INTO log_digest VALUES (1)")
    conn.commit()
    with patch.object(admin, "RESETTABLE_TABLES", ["log_digest"]), caplog.at_level(logging.DEBUG, logger=admin.logger.name):
        r = c.post("/database/reset", params={"table": "log_digest", "confirm": "log_digest"}, headers=ADMIN)
    assert r.status_code == 200 and backups == []
    assert conn.execute("SELECT COUNT(*) FROM log_digest").fetchone()[0] == 0
    # a WARNING+ line would be stored back into log_digest by the digest handler
    assert not [x for x in caplog.records if x.levelno >= logging.WARNING]
