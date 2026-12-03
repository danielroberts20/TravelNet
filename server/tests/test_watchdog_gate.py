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
