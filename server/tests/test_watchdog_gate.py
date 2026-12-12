"""Tests for scripts/tn-watchdog-gate (the Watchdog's restricted SSH command gate)."""

import importlib.machinery
import importlib.util
import subprocess
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

PATH = Path(__file__).resolve().parents[2] / "scripts" / "tn-watchdog-gate"
loader = importlib.machinery.SourceFileLoader("tn_watchdog_gate", str(PATH))
g = importlib.util.module_from_spec(importlib.util.spec_from_loader(loader.name, loader))
loader.exec_module(g)


@pytest.fixture(autouse=True)
def _no_syslog():
    """Tests must not write fake RUN/REFUSED lines into the real audit journal."""
    with patch.object(g.syslog, "syslog"), patch.object(g.syslog, "openlog"):
        yield


@pytest.mark.parametrize("raw,verb,args", [
    ("status", "status", []),
    ("restart-stack", "restart-stack", []),
    ("rebuild-stack", "rebuild-stack", []),
    ("reboot-graceful", "reboot-graceful", []),
    ("restart-container travelnet", "restart-container", ["travelnet"]),
    ("ping", "ping", []),
    ("probe", "probe", []),
    ("check-prefect-serve", "check-prefect-serve", []),
    ("logs travelnet", "logs", ["travelnet"]),
    ("logs prefect-server", "logs", ["prefect-server"]),
    ("restart-container server-prefect-worker-1", "restart-container", ["server-prefect-worker-1"]),
])
def test_valid_requests(raw, verb, args):
    assert g.parse_request(raw) == (verb, args)


@pytest.mark.parametrize("raw", [
    None, "", "   ", "ls", "bash", "status; rm -rf /", "status && id", "status | cat",
    "status $(id)", "status `id`", "status\nid", "status > /tmp/x", "STATUS",
    "restart-container", "restart-container nope", "restart-container prefect-server",
    "restart-container travelnet extra", "restart-container ../travelnet",
    "restart-container travelnet;id", "restart-stack now", "reboot-graceful now",
    "status --help", "rebuild-stack -f", "x" * 200,
    "ping now", "check-prefect-serve x", "logs", "logs nope", "logs travelnet extra", "logs ../travelnet",
    "logs travelnet;id", "logs $(id)",
])
def test_refused_requests(raw):
    with pytest.raises(g.Refused):
        g.parse_request(raw)


def test_prefect_server_never_allowed():
    assert "prefect-server" not in g.ALLOWED_CONTAINERS


def test_command_mapping_is_fixed_argv_without_shell():
    assert g.command_for("restart-container", ["trevor"])[0] == ["docker", "restart", "trevor"]
    argv, cwd, _, _ = g.command_for("restart-stack", [])
    assert argv == ["docker", "compose", "up", "-d"] and cwd == g.COMPOSE_DIR
    assert g.command_for("rebuild-stack", [])[0] == ["./build.sh"]
    assert g.command_for("reboot-graceful", [])[0][-1] == "watchdog"
    with pytest.raises(g.Refused):
        g.command_for("anything-else", [])


def test_main_refusal_exit_code_and_no_subprocess(capsys):
    with patch.object(g.subprocess, "run") as run:
        assert g.main("ls -la") == g.EXIT_REFUSED
        assert g.main(None) == g.EXIT_REFUSED
    run.assert_not_called()
    assert "refused" in capsys.readouterr().err


def test_main_runs_allowed_verb_under_lock(tmp_path):
    with patch.object(g, "LOCK_FILE", str(tmp_path / "lock")), \
         patch.object(g.subprocess, "run", return_value=MagicMock(returncode=0)) as run:
        assert g.main("restart-container travelnet") == 0
    assert run.call_args[0][0] == ["docker", "restart", "travelnet"]
    assert "shell" not in run.call_args.kwargs


def test_busy_lock_returns_75(tmp_path):
    import fcntl
    lock_path = tmp_path / "lock"
    with open(lock_path, "w") as held, patch.object(g, "LOCK_FILE", str(lock_path)):
        fcntl.flock(held, fcntl.LOCK_EX)
        with patch.object(g.subprocess, "run") as run:
            assert g.main("restart-stack") == g.EXIT_BUSY
        run.assert_not_called()


def test_timeout_returns_124(tmp_path):
    with patch.object(g, "LOCK_FILE", str(tmp_path / "lock")), \
         patch.object(g.subprocess, "run", side_effect=subprocess.TimeoutExpired("x", 1)):
        assert g.main("restart-stack") == 124


def test_status_prints_report_and_containers(tmp_path, capsys):
    report = tmp_path / "r.json"
    report.write_text('{"status": "ok"}')
    with patch.object(g, "REPORT_FILE", report), \
         patch.object(g.subprocess, "run", return_value=MagicMock(stdout="travelnet Up 1h\n", stderr="")):
        assert g.main("status") == 0
    out = capsys.readouterr().out
    assert '"status": "ok"' in out and "travelnet Up 1h" in out


def test_status_survives_missing_report(tmp_path, capsys):
    with patch.object(g, "REPORT_FILE", tmp_path / "none.json"), \
         patch.object(g.subprocess, "run", return_value=MagicMock(stdout="", stderr="")):
        assert g.main("status") == 0
    assert "unreadable" in capsys.readouterr().out


def test_ping_prints_ok(capsys):
    assert g.main("ping") == 0
    assert capsys.readouterr().out.strip() == "ok"


@pytest.mark.parametrize("returncode,stdout,expected", [
    (0, "python\0deployments.py\0", "ok"), (0, "python\0other.py\0", "dead"), (1, "", "dead")])
def test_check_prefect_serve(returncode, stdout, expected, capsys):
    with patch.object(g.subprocess, "run", return_value=MagicMock(returncode=returncode, stdout=stdout)) as run:
        assert g.main("check-prefect-serve") == 0
    assert capsys.readouterr().out.strip() == expected
    assert run.call_args[0][0] == ["docker", "exec", "server-prefect-worker-1", "cat", "/proc/1/cmdline"]


def test_check_prefect_serve_survives_docker_failure(capsys):
    with patch.object(g.subprocess, "run", side_effect=OSError):
        assert g.main("check-prefect-serve") == 0
    assert capsys.readouterr().out.strip() == "dead"


def test_logs_returns_last_200_lines_and_passes_container(capsys):
    text = "\n".join(f"line {i}" for i in range(500))
    with patch.object(g.subprocess, "run", return_value=MagicMock(returncode=0, stdout=text, stderr="")) as run:
        assert g.main("logs trevor") == 0
    out = capsys.readouterr().out.splitlines()
    assert len(out) == 200 and out[-1] == "line 499" and out[0] == "line 300"
    assert run.call_args[0][0] == ["docker", "logs", "--since", "6m", "trevor"]


def test_logs_propagates_docker_failure(capsys):
    with patch.object(g.subprocess, "run", return_value=MagicMock(returncode=1, stdout="", stderr="No such container")):
        assert g.main("logs travelnet") == 1


def test_read_only_verbs_do_not_take_the_mutation_lock(tmp_path):
    with patch.object(g, "LOCK_FILE", str(tmp_path / "lock")), \
         patch.object(g.subprocess, "run", return_value=MagicMock(returncode=0, stdout="", stderr="")):
        import fcntl
        with open(tmp_path / "lock", "w") as held:
            fcntl.flock(held, fcntl.LOCK_EX)
            assert g.main("logs travelnet") == 0         # not blocked by a running restart
            assert g.main("ping") == 0


# ---- probe ----

def test_probe_is_read_only_and_takes_no_arguments():
    assert "probe" in g.READ_ONLY_VERBS
    for raw in ("probe now", "probe travelnet", "probe; reboot"):
        with pytest.raises(g.Refused):
            g.parse_request(raw)


def _probe_with(tmp_path, backup_ages_h=(), docker_out="travelnet\ntrevor\n", docker_rc=0, ismount=lambda p: True,
                usage=(1000, 500, 500)):
    import os as _os, time as _time
    d = tmp_path / "db"
    d.mkdir()
    for i, age in enumerate(backup_ages_h):
        f = d / f"b{i}.db.zst"
        f.write_text("x")
        t = _time.time() - age * 3600
        _os.utime(f, (t, t))
    du = MagicMock(total=usage[0], used=usage[1], free=usage[2])
    with patch.object(g, "PROBE_BACKUP_DIR", d), patch.object(g.os.path, "ismount", ismount), \
         patch.object(g.shutil, "disk_usage", return_value=du), \
         patch.object(g.subprocess, "run", return_value=MagicMock(stdout=docker_out, stderr="", returncode=docker_rc)):
        return g.probe_facts()


def test_probe_reports_mounts_disk_backup_and_containers(tmp_path):
    f = _probe_with(tmp_path, backup_ages_h=(30, 5))
    assert f["schema"] == 1 and set(f["mounts"]) == {"/mnt/ssd", "/mnt/linux", "/"}
    assert f["mounts"]["/mnt/ssd"] == {"mounted": True, "used_pct": 50.0}
    assert f["backup"]["newest_age_h"] == pytest.approx(5.0, abs=0.1)
    assert f["running"] == ["travelnet", "trevor"]


def test_probe_sees_a_missing_mount_and_no_backups(tmp_path):
    f = _probe_with(tmp_path, ismount=lambda p: p != "/mnt/linux")
    assert f["mounts"]["/mnt/linux"] == {"mounted": False, "used_pct": None}
    assert f["mounts"]["/"]["mounted"] is True
    assert f["backup"] == {"newest_age_h": None}


def test_probe_survives_docker_failure_and_unreadable_backup_dir(tmp_path):
    f = _probe_with(tmp_path, docker_rc=1)
    assert f["running"] is None
    with patch.object(g, "PROBE_BACKUP_DIR", tmp_path / "does-not-exist"), \
         patch.object(g.os.path, "ismount", lambda p: True), \
         patch.object(g.shutil, "disk_usage", side_effect=OSError("io")), \
         patch.object(g.subprocess, "run", side_effect=OSError("no docker")):
        f = g.probe_facts()
    assert f["running"] is None and f["mounts"]["/mnt/ssd"] == {"mounted": None, "used_pct": None}
    assert f["backup"]["newest_age_h"] is None


def test_probe_prints_one_json_line(tmp_path, capsys):
    import json
    with patch.object(g, "probe_facts", return_value={"schema": 1, "running": []}):
        assert g.main("probe") == 0
    out = capsys.readouterr().out.strip()
    assert "\n" not in out and json.loads(out) == {"schema": 1, "running": []}


def test_probe_does_not_take_the_mutation_lock(tmp_path):
    with patch.object(g, "LOCK_FILE", str(tmp_path / "lock")), \
         patch.object(g, "probe_facts", return_value={}), patch.object(g, "run_locked") as locked:
        g.main("probe")
    locked.assert_not_called()
