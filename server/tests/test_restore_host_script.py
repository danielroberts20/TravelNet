# End-to-end tests of scripts/restore_db_host.sh on throwaway databases, with docker / curl stubbed (they only log
# their arguments, so nothing is stopped or notified). sqlite3, sha256sum and flock are the real ones.
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import time
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "restore_db_host.sh"

pytestmark = pytest.mark.skipif(
    not all(shutil.which(t) for t in ("sqlite3", "sha256sum", "flock")), reason="needs sqlite3, sha256sum, flock")

CURL_STUB = """#!/bin/bash
echo "curl $*" >> "$STUB_LOG"
case "$*" in *"-K -"*) cat >> "$STUB_LOG.stdin";; esac
case "$*" in
  *health.invalid*) [ "$HEALTH_MODE" = "down" ] && printf '000' || printf '200' ;;
esac
exit 0
"""
DOCKER_STUB = """#!/bin/bash
echo "docker $*" >> "$STUB_LOG"
case "$*" in *stop*) [ -n "$DOCKER_FAIL_STOP" ] && exit 1;; esac
exit 0
"""


def make_db(path, marker, core=True):
    conn = sqlite3.connect(path)
    if core:
        for t in ("location_overland", "transactions", "health_quantity"):
            conn.execute(f"CREATE TABLE {t} (id INTEGER)")
    conn.execute("CREATE TABLE marker (v TEXT)")
    conn.execute("INSERT INTO marker VALUES (?)", (marker,))
    conn.commit()
    conn.close()


def marker_of(path):
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        return conn.execute("SELECT v FROM marker").fetchone()[0]
    finally:
        conn.close()


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


class Rig:
    def __init__(self, tmp):
        self.tmp = tmp
        self.bin = tmp / "bin"
        self.bin.mkdir()
        for name, body in (("curl", CURL_STUB), ("docker", DOCKER_STUB)):
            (self.bin / name).write_text(body)
            (self.bin / name).chmod(0o755)
        self.data = tmp / "data"
        self.rdir = self.data / "restore"
        self.rdir.mkdir(parents=True)
        self.compose = tmp / "compose"
        self.compose.mkdir()
        self.log = tmp / "calls.log"
        self.log.write_text("")
        self.env_file = tmp / ".env"
        self.env_file.write_text(
            "CUSTOM_NOTIFICATION_TIME_SENSITIVE=http://notify.invalid/hook\n"
            "WATCHDOG_MAINTENANCE_URL=http://wd.invalid/maintenance\nWATCHDOG_ADMIN_TOKEN=wd-secret\n")
        self.db = self.data / "travel.db"
        make_db(self.db, "ORIGINAL")
        # leave a WAL file next to it, as a running database would
        (self.data / "travel.db-wal").write_bytes(b"old-wal")
        self.env_extra = {}

    def stage(self, marker="RESTORED", core=True, corrupt=False):
        make_db(self.rdir / "staged.db", marker, core)
        digest = sha(self.rdir / "staged.db")
        if corrupt:
            with open(self.rdir / "staged.db", "r+b") as f:     # damage the file, then take the checksum of the damage
                f.write(b"this is not a sqlite database" * 20)
            digest = sha(self.rdir / "staged.db")
        return digest

    def request(self, digest, age=0, text=None):
        (self.rdir / "request.txt").write_text(text or f"sha256={digest}\nrequested_at={int(time.time()) - age}\n")

    def run(self, **extra):
        env = {
            "PATH": f"{self.bin}:/usr/bin:/bin", "HOME": str(self.tmp), "STUB_LOG": str(self.log),
            "HEALTH_MODE": "", "DOCKER_FAIL_STOP": "",
            "TRAVELNET_ENV_FILE": str(self.env_file), "TRAVELNET_COMPOSE_DIR": str(self.compose),
            "TRAVELNET_DATA_DIR": str(self.data), "HEALTH_URL": "http://health.invalid/",
            "HEALTH_WAIT_S": "1", "HEALTH_POLL_S": "0", **self.env_extra, **extra,
        }
        return subprocess.run(["bash", str(SCRIPT)], env=env, capture_output=True, text=True, timeout=60)

    def calls(self):
        return self.log.read_text().splitlines()

    def docker_calls(self):
        return [c.split(" ", 1)[1].split()[0] for c in self.calls() if c.startswith("docker ")]

    def status(self):
        return json.loads((self.rdir / "status.json").read_text())

    def snapshots(self):
        return sorted(p for p in self.rdir.glob("pre_restore_*"))


@pytest.fixture
def rig(tmp_path):
    return Rig(tmp_path)


def test_success_swaps_the_database_and_keeps_the_old_one_whole(rig):
    digest = rig.stage()
    rig.request(digest)
    r = rig.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert marker_of(rig.db) == "RESTORED" and sha(rig.db) == digest
    (snap,) = rig.snapshots()
    assert marker_of(snap / "travel.db") == "ORIGINAL"
    assert (snap / "travel.db-wal").read_bytes() == b"old-wal"           # the old WAL travels with the old database
    assert not (rig.data / "travel.db-wal").exists()                      # and is not left to be replayed into the new
    assert not (rig.rdir / "request.txt").exists() and not (rig.rdir / "staged.db").exists()
    assert rig.status()["state"] == "ok"
    assert rig.docker_calls() == ["compose", "compose"]
    assert [c for c in rig.calls() if c.startswith("docker")][0].startswith("docker compose stop")
    assert [c for c in rig.calls() if c.startswith("docker")][1].startswith("docker compose start")
    assert any("-X POST http://wd.invalid/maintenance" in c for c in rig.calls())
    assert any("-X DELETE http://wd.invalid/maintenance" in c for c in rig.calls())
    assert "wd-secret" not in "\n".join(rig.calls())                       # the token never appears in an argument


@pytest.mark.parametrize("why,kwargs", [
    ("checksum", {"text": "sha256=" + "0" * 64 + f"\nrequested_at={int(time.time())}\n"}),
    ("stale", {"age": 7200}),
    ("malformed", {"text": "sha256=zzz\nrequested_at=abc\n"}),
])
def test_bad_requests_are_rejected_without_touching_anything(rig, why, kwargs):
    digest = rig.stage()
    rig.request(digest, **kwargs)
    r = rig.run()
    assert r.returncode == 0
    assert marker_of(rig.db) == "ORIGINAL" and rig.docker_calls() == []
    assert rig.status()["state"] == "rejected" and not (rig.rdir / "request.txt").exists()


def test_a_symlinked_staged_file_is_rejected(rig, tmp_path):
    digest = rig.stage()
    real = tmp_path / "elsewhere.db"
    (rig.rdir / "staged.db").rename(real)
    (rig.rdir / "staged.db").symlink_to(real)
    rig.request(digest)
    rig.run()
    assert marker_of(rig.db) == "ORIGINAL" and rig.docker_calls() == [] and rig.status()["state"] == "rejected"


def test_a_corrupt_staged_file_stops_then_restarts_and_changes_nothing(rig):
    digest = rig.stage(corrupt=True)
    rig.request(digest)
    r = rig.run()
    assert r.returncode == 1
    assert marker_of(rig.db) == "ORIGINAL" and (rig.data / "travel.db-wal").read_bytes() == b"old-wal"
    assert [c.split()[2] for c in rig.calls() if c.startswith("docker")] == ["stop", "start"]
    assert rig.status()["state"] == "failed" and not rig.snapshots()


def test_a_backup_missing_core_tables_is_refused(rig):
    digest = rig.stage(core=False)
    rig.request(digest)
    assert rig.run().returncode == 1
    assert marker_of(rig.db) == "ORIGINAL" and rig.status()["state"] == "failed"


def test_if_the_api_never_comes_back_everything_is_rolled_back(rig):
    digest = rig.stage()
    rig.request(digest)
    r = rig.run(HEALTH_MODE="down")
    assert r.returncode == 1
    assert marker_of(rig.db) == "ORIGINAL"
    assert (rig.data / "travel.db-wal").read_bytes() == b"old-wal"        # the original WAL is back too
    assert rig.status()["state"] == "rolled_back"
    assert [c.split()[2] for c in rig.calls() if c.startswith("docker")] == ["stop", "start", "stop", "start"]
    assert list(rig.rdir.glob("failed_restore_*.db"))                      # the failed new database is kept for inspection
    assert any("-X DELETE http://wd.invalid/maintenance" in c for c in rig.calls())


def test_if_the_services_cannot_be_stopped_nothing_is_changed(rig):
    digest = rig.stage()
    rig.request(digest)
    r = rig.run(DOCKER_FAIL_STOP="1")
    assert r.returncode == 1
    assert marker_of(rig.db) == "ORIGINAL" and (rig.rdir / "staged.db").exists()
    assert rig.status()["state"] == "failed"


def test_no_request_means_nothing_happens(rig):
    assert rig.run().returncode == 0 and rig.docker_calls() == []
