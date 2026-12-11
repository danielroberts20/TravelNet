# tests/test_pushcut_rotation.py
#
# The Pushcut secret rotation tool (scripts/rotate_pushcut_secret.py and its remote half scripts/pushcut_env.py).
# Everything runs on temporary files and a fake `ssh`: no real file, host or Pushcut account is touched.

import io
import os
import stat
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"
sys.path.insert(0, str(SCRIPTS))

import pushcut_env as pe            # noqa: E402
import rotate_pushcut_secret as rot  # noqa: E402

OLD = "OldSecretOldSecret1"
NEW = "BrandNew-Secret_22xyz"

ENV = f"""# comment
UPLOAD_TOKEN=abc
WARNING_NOTIFICATION="https://api.pushcut.io/{OLD}/notifications/TravelNet%20warning"
ERROR_NOTIFICATION="https://api.pushcut.io/{OLD}/notifications/TravelNet%20error"
HEALTH_GAP_NOTIFICATION=https://api.pushcut.io/{OLD}/notifications/Health%20Gap%20Notification  # trailing
OTHER=https://example.com/{OLD}/x
"""


def test_scan_counts_urls_and_distinct_secrets():
    assert pe.scan_text(ENV) == (3, [OLD])          # the example.com URL is not a Pushcut URL
    assert pe.scan_text("nothing here") == (0, [])
    mixed = ENV + "X=https://api.pushcut.io/Another-One-1234/notifications/a\n"
    assert pe.scan_text(mixed)[0] == 4 and len(pe.scan_text(mixed)[1]) == 2


def test_rewrite_replaces_every_url_and_nothing_else():
    text, count, changed = pe.rewrite_text(ENV, NEW)
    assert changed and count == 3
    assert OLD not in text.replace("example.com/" + OLD, "")      # only the unrelated example.com line still has it
    assert text.count(f"api.pushcut.io/{NEW}/notifications/") == 3
    assert "UPLOAD_TOKEN=abc" in text and "# trailing" in text and f"https://example.com/{OLD}/x" in text


def test_rewrite_refuses_zero_or_several_secrets_and_is_idempotent():
    with pytest.raises(ValueError):
        pe.rewrite_text("A=1\n", NEW)
    with pytest.raises(ValueError):
        pe.rewrite_text(ENV + "X=https://api.pushcut.io/Another-One-1234/notifications/a\n", NEW)
    once, _, _ = pe.rewrite_text(ENV, NEW)
    assert pe.rewrite_text(once, NEW)[2] is False


def _run_main(mode, path, secret=""):
    out = io.StringIO()
    real = sys.stdout
    sys.stdout = out
    try:
        rc = pe.main(["x", mode, str(path)], io.StringIO(secret + "\n"))
    finally:
        sys.stdout = real
    return rc, out.getvalue()


def test_scan_changes_nothing_and_prints_no_secret(tmp_path):
    f = tmp_path / ".env"
    f.write_text(ENV)
    rc, out = _run_main("scan", f)
    assert rc == 0 and "3 URL(s)" in out and OLD not in out
    assert f.read_text() == ENV and list(tmp_path.iterdir()) == [f]


def test_apply_backs_up_replaces_checks_and_keeps_the_mode(tmp_path):
    f = tmp_path / ".env"
    f.write_text(ENV)
    f.chmod(0o600)
    rc, out = _run_main("apply", f, NEW)
    assert rc == 0 and out.startswith("CHANGED 3 URL(s)")
    assert NEW not in out and OLD not in out                          # secrets are never printed
    backups = [p for p in tmp_path.iterdir() if ".bak-pushcut-" in p.name]
    assert len(backups) == 1 and backups[0].read_text() == ENV
    assert stat.S_IMODE(f.stat().st_mode) == 0o600 and stat.S_IMODE(backups[0].stat().st_mode) == 0o600
    assert pe.scan_text(f.read_text()) == (3, [NEW])
    rc2, out2 = _run_main("apply", f, NEW)                            # run again: nothing to do, no second backup
    assert rc2 == 0 and out2.startswith("UNCHANGED")
    assert len([p for p in tmp_path.iterdir() if ".bak-pushcut-" in p.name]) == 1


@pytest.mark.parametrize("bad", ["", "short", "has space in it", "semi;colon-secret-long"])
def test_apply_rejects_a_malformed_new_secret(tmp_path, bad):
    f = tmp_path / ".env"
    f.write_text(ENV)
    rc, out = _run_main("apply", f, bad)
    assert rc == 2 and f.read_text() == ENV


# ── the orchestrator, with a fake ssh ──────────────────────────────────────────────────────────────────────────

class FakeSsh:
    """Runs the remote command locally against temp files by swapping the host's path for a local one."""

    def __init__(self, files):
        self.files, self.calls = files, []

    def __call__(self, argv, input="", **kw):
        self.calls.append((argv, input))
        host, command = argv[-2], argv[-1]
        mode, path = command.split()[-2], command.split()[-1].strip("'")
        local = self.files[(host, path)]
        out = io.StringIO()
        real = sys.stdout
        sys.stdout = out
        try:
            rc = pe.main(["x", mode, str(local)], io.StringIO(input))
        finally:
            sys.stdout = real
        return SimpleNamespace(returncode=rc, stdout=out.getvalue(), stderr="")


@pytest.fixture
def fleet(tmp_path, monkeypatch):
    monkeypatch.delenv("TN_MAIN_HOST", raising=False)
    monkeypatch.delenv("TN_WATCHDOG_HOST", raising=False)
    files = {}
    for host, path in [(h, p) for _, h, p in rot.targets("travelnet", "watchdog")]:
        local = tmp_path / (host + path.replace("/", "_"))
        local.write_text(ENV)
        files[(host, path)] = local
    return files


def test_the_secret_only_ever_travels_on_standard_input(fleet):
    ssh = FakeSsh(fleet)
    answers = iter([NEW, NEW])
    rc = rot.main(["--apply"], prompt=lambda _: next(answers), run=ssh)
    assert rc == 0
    for argv, _ in ssh.calls:
        assert NEW not in " ".join(argv) and OLD not in " ".join(argv)       # never in a command line
    assert any(inp.strip() == NEW for _, inp in ssh.calls)                    # but it did reach the remote side
    assert all(pe.scan_text(p.read_text()) == (3, [NEW]) for p in fleet.values())


def test_looking_changes_nothing(fleet, capsys):
    before = {k: v.read_text() for k, v in fleet.items()}
    assert rot.main([], run=FakeSsh(fleet)) == 0
    assert {k: v.read_text() for k, v in fleet.items()} == before
    assert "look only" in capsys.readouterr().out


def test_nothing_is_changed_if_any_file_cannot_be_scanned(fleet):
    key = next(k for k in fleet if "watchdog" in k[0])
    fleet[key].write_text("no urls\n")
    before = {k: v.read_text() for k, v in fleet.items()}
    assert rot.main(["--apply"], prompt=lambda _: NEW, run=FakeSsh(fleet)) == 1
    assert {k: v.read_text() for k, v in fleet.items()} == before


def test_different_entries_abort(fleet):
    answers = iter([NEW, NEW + "x"])
    with pytest.raises(SystemExit):
        rot.main(["--apply"], prompt=lambda _: next(answers), run=FakeSsh(fleet))


def test_skip_constellation_leaves_that_file_alone(fleet):
    ssh = FakeSsh(fleet)
    assert rot.main(["--apply", "--skip-constellation"], prompt=lambda _: NEW, run=ssh) == 0
    untouched = [p for (h, path), p in fleet.items() if "Constellation" in path]
    assert untouched and all(p.read_text() == ENV for p in untouched)


def test_test_push_takes_the_url_from_the_env_file_via_stdin(tmp_path):
    """The shell snippet runs for real here, with a fake curl on PATH that records what it was given."""
    env = tmp_path / ".env"
    env.write_text(ENV)
    shim = tmp_path / "bin"
    shim.mkdir()
    (shim / "curl").write_text('#!/bin/sh\necho "ARGS:$*"\ncat\n')
    (shim / "curl").chmod(0o755)

    def local(argv, **kw):
        return subprocess.run(["bash", "-c", argv[-1]], capture_output=True, text=True,
                              env={**os.environ, "PATH": f"{shim}:{os.environ['PATH']}"})

    r = rot.send_test_push("h", str(env), run=local)
    assert f'url = "https://api.pushcut.io/{OLD}/notifications/TravelNet%20warning"' in r.stdout
    assert OLD not in r.stdout.split("\n")[0]                       # not in curl's own arguments
    assert "-X POST" in r.stdout and "-K -" in r.stdout
