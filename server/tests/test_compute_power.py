"""GPU PC power guard, TravelNet side: the rule, wake records, leases, heartbeats, pushes, routes, the check flow, and
the PC's boot script (pc/wsl/run.sh) with stubbed commands. Plan: docs plans/PC_POWER_GUARD.md."""

import json
import os
import sqlite3
import stat
import subprocess
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import pytest
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient

from compute import power

REPO = Path(__file__).resolve().parents[2]
CASES = json.loads((REPO / "pc" / "guard_cases.json").read_text())["cases"]
T0 = datetime(2026, 12, 4, 9, 0, tzinfo=timezone.utc)
COMPUTE = {"Authorization": "Bearer compute-token"}
UPLOAD = {"Authorization": "Bearer upload-token"}


def mem_db():
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    from database.compute.power import ComputePowerTable
    with patch("database.compute.power.get_conn", lambda: conn):
        ComputePowerTable().init()
    return conn


# ── the rule (shared with the PowerShell guard) ──────────────────────────────

@pytest.mark.parametrize("case", CASES, ids=[c["name"] for c in CASES])
def test_guard_rule_matches_the_shared_cases(case):
    p = power.parse
    d = power.guard_decision(now=p(case["now"]), boot=p(case["boot"]), humans=case["humans"],
                             marker_at=p(case["marker_at"]), lease_until=p(case["lease_until"]),
                             shutdown_requested_at=p(case["shutdown_requested_at"]),
                             hard_limit_hours=case["hard_limit_hours"], grace_minutes=case["grace_minutes"])
    got = {**d, "deadline": power.fmt(d["deadline"])}
    assert got == case["expect"]


def test_shared_cases_cover_every_reason_and_action():
    reasons = {c["expect"]["reason"] for c in CASES}
    assert reasons == {"hard_limit", "lease", "grace", "person_signed_in", "shutdown_requested"}
    assert {c["expect"]["action"] for c in CASES} == {"none", "shutdown"}


def test_powershell_rule_has_the_same_branches():
    """The PowerShell copy cannot run here; at least pin that it names the same reasons and the same comparisons."""
    ps = (REPO / "pc" / "windows" / "guard-rule.ps1").read_text()
    for token in ('"person_signed_in"', '"shutdown_requested"', '"hard_limit"', '"grace"', '"lease"',
                  "$MarkerAt -ge $Boot", "$ShutdownRequestedAt -ge $Boot", "$LeaseUntil -gt $deadline",
                  "$Now -ge $deadline"):
        assert token in ps, token


# ── storage ───────────────────────────────────────────────────────────────────

def test_wake_is_recorded_and_survives_without_tmp():
    conn = mem_db()
    assert power.last_wake(conn) is None
    power.record_wake(conn, "api", T0)
    assert power.last_wake(conn) == "2026-12-04T09:00:00Z"


def test_a_new_wake_keeps_a_running_lease_but_not_a_shutdown_request():
    conn = mem_db()
    power.record_wake(conn, "api", T0)
    power.set_lease(conn, 48, "training", T0, 168)
    power.request_shutdown(conn, T0 + timedelta(hours=1))
    power.record_wake(conn, "shortcut", T0 + timedelta(hours=2))
    row = power.latest(conn)
    assert row["lease_until"] == "2026-12-06T09:00:00Z" and row["lease_reason"] == "training"
    assert row["shutdown_requested_at"] is None and row["source"] == "shortcut"


def test_lease_is_capped_replaced_and_ended():
    conn = mem_db()
    until = power.set_lease(conn, 500, "long", T0, 168)
    assert until == T0 + timedelta(hours=168)
    power.set_lease(conn, 2, "short", T0, 168)
    assert power.latest(conn)["lease_until"] == "2026-12-04T11:00:00Z"
    power.end_lease(conn, T0)
    assert power.latest(conn)["lease_until"] is None
    with pytest.raises(ValueError):
        power.set_lease(conn, 0, "", T0, 168)


def test_lease_view_hides_an_expired_lease_and_carries_limits():
    conn = mem_db()
    power.record_wake(conn, "api", T0)
    power.set_lease(conn, 1, "x", T0, 168)
    limits = {"hard_limit_hours": 24.0, "grace_minutes": 60.0, "lease_max_hours": 168.0, "wake_window_seconds": 600}
    assert power.lease_view(conn, T0, limits)["lease_until"] == "2026-12-04T10:00:00Z"
    later = power.lease_view(conn, T0 + timedelta(hours=2), limits)
    assert later["lease_until"] is None and later["hard_limit_hours"] == 24.0 and later["woken_at"] == "2026-12-04T09:00:00Z"


# ── pushes ────────────────────────────────────────────────────────────────────

def hb_row(conn, now, **hb):
    base = {"mode": "live", "situation": "wake", "reason": "hard_limit", "deadline": None, "action": "none",
            "boot_time": "2026-12-04T08:55:45Z", "ssh_logins": []}
    return power.store_heartbeat(conn, {**base, **hb}, now)


def pushes(row, now, **kw):
    kw.setdefault("pc_reachable", True)
    kw.setdefault("silent_minutes", 30)
    out, notified = power.plan_notifications(row, now, **kw)
    return [t for t, _ in out], notified


def test_soon_push_once_in_live_mode_only():
    conn = mem_db()
    row = hb_row(conn, T0, deadline="2026-12-04T09:40:00Z")
    titles, notified = pushes(row, T0)
    assert titles == ["💻 PC shuts down soon"]
    power.save_notified(conn, row["id"], notified)
    assert pushes(power.latest(conn), T0 + timedelta(minutes=5))[0] == []
    row = hb_row(conn, T0, mode="shadow", deadline="2026-12-04T09:40:00Z")
    assert pushes(row, T0)[0] == []


def test_overdue_live_and_shadow_would_have():
    conn = mem_db()
    now = T0 + timedelta(minutes=30)
    assert pushes(hb_row(conn, now, deadline="2026-12-04T09:00:00Z"), now)[0] == ["💻 PC still on past its deadline"]
    conn = mem_db()
    assert pushes(hb_row(conn, now, mode="shadow", deadline="2026-12-04T09:00:00Z"), now)[0] == \
        ["💻 Power guard (shadow): would shut down"]


def test_no_overdue_after_the_guard_shut_the_pc_down():
    """2026-12-06: the guard met a 06:02 deadline at its 06:06 run (action=shutdown, PC off at 06:07). That report
    stayed fresh for 20 minutes, so at 06:23 the overdue rule pushed "still on past its deadline" for a PC that was off."""
    conn = mem_db()
    deadline = T0
    reported = deadline + timedelta(minutes=4)
    row = hb_row(conn, reported, deadline="2026-12-04T09:00:00Z", reason="grace", action="shutdown")
    titles, notified = pushes(row, reported)
    assert titles == ["💻 PC turned off by the power guard"]
    power.save_notified(conn, row["id"], notified)
    later = deadline + timedelta(minutes=21)            # past OVERDUE_MINUTES, report still fresh
    assert pushes(power.latest(conn), later)[0] == []
    assert pushes(power.latest(conn), later, pc_reachable=None)[0] == []


def test_no_overdue_when_the_pc_cannot_be_reached():
    conn = mem_db()
    now = T0 + timedelta(minutes=30)
    assert pushes(hb_row(conn, now - timedelta(minutes=5), deadline="2026-12-04T09:00:00Z"), now, pc_reachable=False)[0] == []


def test_no_overdue_while_a_person_is_signed_in():
    conn = mem_db()
    now = T0 + timedelta(minutes=30)
    assert pushes(hb_row(conn, now, situation="person_signed_in", deadline="2026-12-04T09:00:00Z"), now)[0] == []


def test_silent_only_when_reachable_and_heartbeats_stopped():
    conn = mem_db()
    row = hb_row(conn, T0, deadline="2026-12-05T09:00:00Z")
    later = T0 + timedelta(minutes=45)
    assert pushes(row, later, pc_reachable=False)[0] == []
    assert pushes(row, later)[0] == ["💻 Power guard silent"]
    assert pushes(row, T0 + timedelta(minutes=10))[0] == []


def test_never_any_heartbeat_means_no_silent_push():
    conn = mem_db()
    power.record_wake(conn, "api", T0)
    assert pushes(power.latest(conn), T0 + timedelta(hours=3))[0] == []


def test_turned_off_by_the_guard_and_admin_logins_are_pushed_once():
    conn = mem_db()
    login = {"time": "2026-12-04T09:05:00Z", "user": "admin", "address": "100.64.0.9"}
    row = hb_row(conn, T0, action="shutdown", deadline="2026-12-04T09:00:00Z", reason="hard_limit", ssh_logins=[login])
    titles, notified = pushes(row, T0, include_logins=True)
    assert "💻 PC turned off by the power guard" in titles and "🔐 Admin login to the PC" in titles
    power.save_notified(conn, row["id"], notified)
    assert pushes(power.latest(conn), T0, include_logins=True)[0] == []


# ── routes ────────────────────────────────────────────────────────────────────

@pytest.fixture
def api():
    conn = mem_db()

    @contextmanager
    def get_conn():
        yield conn

    from compute import router as r
    app = FastAPI()
    app.include_router(r.router, prefix="/compute")
    sent = []
    with patch("auth.settings") as s, patch.object(r, "get_conn", get_conn), patch.object(r, "wake_pc") as wake, \
            patch.object(r, "shutdown_now", return_value={"route": "wsl", "error": None}) as shut, patch.object(r, "send_notification", lambda **kw: sent.append(kw)), \
            patch.object(r, "_now", lambda: T0):
        s.upload_token, s.compute_api_token = "upload-token", "compute-token"
        with TestClient(app) as c:
            yield c, conn, wake, shut, sent


def test_wake_records_then_sends(api):
    c, conn, wake, _, _ = api
    assert c.post("/compute/wake", params={"source": "watchdog"}, headers=COMPUTE).status_code == 200
    assert wake.called and power.latest(conn)["source"] == "watchdog"
    c.post("/compute/wake", params={"source": "nonsense"}, headers=UPLOAD)
    assert power.latest(conn)["source"] == "api"


def test_last_wol_reads_the_table_with_the_window(api):
    c, conn, *_ = api
    power.record_wake(conn, "api", T0)
    body = c.get("/compute/last-wol", headers=COMPUTE).json()
    assert body == {"timestamp": "2026-12-04T09:00:00Z", "window_seconds": 600}


def test_last_wol_falls_back_to_the_old_file_when_nothing_is_recorded(api):
    c, *_ = api
    with patch("compute.router.get_last_wol", return_value="1970-01-01T00:00:00+00:00"):
        assert c.get("/compute/last-wol", headers=UPLOAD).json()["timestamp"] == "1970-01-01T00:00:00+00:00"


def test_lease_routes(api):
    c, conn, *_ = api
    r = c.post("/compute/lease", json={"hours": 500, "reason": "training"}, headers=COMPUTE)
    assert r.json() == {"lease_until": "2026-12-11T09:00:00Z", "capped": True}
    view = c.get("/compute/lease", headers=UPLOAD).json()
    assert view["lease_until"] == "2026-12-11T09:00:00Z" and view["hard_limit_hours"] == 24.0
    assert c.post("/compute/lease", json={"hours": 0}, headers=COMPUTE).status_code == 422
    assert c.delete("/compute/lease", headers=COMPUTE).status_code == 200
    assert c.get("/compute/lease", headers=COMPUTE).json()["lease_until"] is None


def test_routes_need_a_token(api):
    c, *_ = api
    for method, url in (("post", "/compute/wake"), ("get", "/compute/lease"), ("post", "/compute/shutdown")):
        assert getattr(c, method)(url).status_code == 401
        assert getattr(c, method)(url, headers={"Authorization": "Bearer wrong"}).status_code == 401


def test_shutdown_records_the_request_even_if_ssh_fails(api):
    c, conn, _, shut, _ = api
    shut.side_effect = RuntimeError("unexpected")
    r = c.post("/compute/shutdown", headers=COMPUTE)
    assert r.status_code == 200 and r.json() == {"status": "requested", "route": None}
    assert power.latest(conn)["shutdown_requested_at"] == "2026-12-04T09:00:00Z"


def test_shutdown_says_which_route_worked(api):
    c, conn, _, shut, _ = api
    shut.return_value = {"route": "windows", "error": None}
    assert c.post("/compute/shutdown", headers=UPLOAD).json() == {"status": "sent", "route": "windows"}


def test_shutdown_says_requested_when_no_route_answered(api):
    """The 2026-12-05 failure: "shutdown command sent" was returned although nothing reached the PC."""
    c, conn, _, shut, _ = api
    shut.return_value = {"route": None, "error": "wsl: SSHException: No existing session"}
    assert c.post("/compute/shutdown", headers=COMPUTE).json() == {"status": "requested", "route": None}
    assert power.latest(conn)["shutdown_requested_at"] == "2026-12-04T09:00:00Z"


def test_heartbeat_takes_only_the_compute_token_and_pushes(api):
    c, conn, _, _, sent = api
    hb = {"mode": "live", "boot_time": "2026-12-04T08:55:45Z", "situation": "wake", "reason": "hard_limit",
          "deadline": "2026-12-04T09:30:00Z", "action": "none", "humans": [], "wsl_up": True,
          "ssh_logins": [{"time": "2026-12-04T08:59:00Z", "user": "admin", "address": "100.64.0.9"}]}
    assert c.post("/compute/heartbeat", json=hb, headers=UPLOAD).status_code == 401
    assert c.post("/compute/heartbeat", json={**hb, "mode": "chaos"}, headers=COMPUTE).status_code == 422
    r = c.post("/compute/heartbeat", json=hb, headers=COMPUTE)
    assert r.status_code == 200 and r.json()["pushed"] == 2
    assert {m["title"] for m in sent} == {"💻 PC shuts down soon", "🔐 Admin login to the PC"}
    assert json.loads(power.latest(conn)["last_heartbeat_json"])["deadline"] == "2026-12-04T09:30:00Z"


def test_heartbeat_is_disabled_without_a_compute_token(api):
    c, *_ = api
    with patch("auth.settings") as s:
        s.upload_token, s.compute_api_token = "upload-token", None
        assert c.post("/compute/heartbeat", json={"mode": "shadow"}, headers=UPLOAD).status_code == 503


def test_the_compute_token_does_not_open_upload_routes():
    import auth
    from fastapi import HTTPException
    with patch("auth.settings") as s:
        s.upload_token, s.compute_api_token = "upload-token", "compute-token"
        with pytest.raises(HTTPException):
            auth.require_upload_token("Bearer compute-token")
        auth.require_compute_or_upload_token("Bearer compute-token")
        auth.require_compute_or_upload_token("Bearer upload-token")


def test_pc_display_route_accepts_the_compute_token():
    src = (REPO / "server" / "app" / "metadata" / "router.py").read_text()
    assert '@router.post("/display/pc", dependencies=[Depends(require_compute_or_upload_token)])' in src


def test_blank_compute_token_setting_is_unset():
    from config.settings import Settings
    assert Settings._compute_token_blank_is_unset("  ") is None
    assert Settings._compute_token_blank_is_unset("abc") == "abc"


# ── the check flow, registration, settings ───────────────────────────────────

def test_check_flow_pushes_silent_once():
    from scheduled_tasks import check_compute_power as m
    conn = mem_db()
    hb_row(conn, T0, deadline="2026-12-05T09:00:00Z")
    sent = []
    with patch.object(m, "send_notification", lambda **kw: sent.append(kw["title"])):
        assert m.run_check(conn, T0 + timedelta(minutes=45), True, 30)["pushed"] == 1
        assert m.run_check(conn, T0 + timedelta(minutes=60), True, 30)["pushed"] == 0
    assert sent == ["💻 Power guard silent"]


def test_check_flow_with_no_rows_is_quiet():
    from scheduled_tasks import check_compute_power as m
    assert m.run_check(mem_db(), T0, True, 30) == {"row": None, "pushed": 0, "reachable": True}


def test_flow_registered_scheduled_and_table_registered():
    from config.schedules import SCHEDULE_CONFIGS
    app = REPO / "server" / "app"
    deployments = (app / "deployments.py").read_text()
    assert "from scheduled_tasks.check_compute_power import check_compute_power_flow" in deployments
    assert '"check-compute-power":         check_compute_power_flow,' in deployments
    cron = SCHEDULE_CONFIGS["check-compute-power"][0]
    assert cron == "7,22,37,52 * * * *" and all(int(m) % 15 for m in cron.split()[0].split(","))
    setup = (app / "database" / "setup.py").read_text()
    assert "from database.compute.power import table as compute_power_table" in setup
    assert "    compute_power_table,\n" in setup


def test_settings_exist():
    import config.general as g
    assert (g.COMPUTE_HARD_LIMIT_HOURS, g.COMPUTE_GRACE_MINUTES, g.COMPUTE_LEASE_MAX_HOURS,
            g.COMPUTE_WAKE_WINDOW_SECONDS, g.COMPUTE_GUARD_SILENT_MINUTES) == (24, 60, 168, 600, 30)


# ── the PC's boot script, with stubbed commands ──────────────────────────────

JQ_STUB = """#!/usr/bin/env python3
import json, sys
expr = sys.argv[-1]
key = expr.strip(".").split(" ")[0]
try:
    v = json.loads(sys.stdin.read() or "null")
    v = v.get(key) if isinstance(v, dict) else None
except ValueError:
    sys.exit(4)
print("" if v is None else v)
"""


def _stub(bin_dir: Path, name: str, body: str):
    p = bin_dir / name
    p.write_text(body)
    p.chmod(p.stat().st_mode | stat.S_IEXEC)


def run_sh(tmp_path, last_wol_json, env_vars=True):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    for name in ("docker", "ping", "sleep"):
        _stub(bin_dir, name, "#!/bin/sh\nexit 0\n")
    reply = tmp_path / "reply.json"
    reply.write_text(last_wol_json)
    _stub(bin_dir, "curl", f'#!/bin/sh\ncase "$*" in *last-wol*) cat "{reply}";; esac\nexit 0\n')
    _stub(bin_dir, "jq", JQ_STUB)
    env_file = tmp_path / "env_vars"
    env_file.write_text("TRAVELNET_URL=http://pi.example:8000\nTRAVELNET_COMPUTE_TOKEN=t\n" if env_vars else "")
    env = {**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}", "ENV_FILE": str(env_file), "RUN_SH_DRY_RUN": "1",
           "MARKER_DIR": str(tmp_path / "wake"), "SERVICES_DIR": str(tmp_path / "services"),
           "SHUTDOWN_EXE": "/fake/shutdown.exe", "HOME": str(tmp_path)}
    out = subprocess.run(["bash", str(REPO / "pc" / "wsl" / "run.sh")], env=env, capture_output=True, text=True,
                         timeout=60)
    return out.stdout + out.stderr


def _iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def test_run_sh_starts_services_after_a_recent_wake(tmp_path):
    now = datetime.now(timezone.utc)
    out = run_sh(tmp_path, json.dumps({"timestamp": _iso(now - timedelta(seconds=90)), "window_seconds": 600}))
    assert "starting the compute services" in out and "DRY: marker" in out and "docker compose" in out
    assert "/fake/shutdown.exe /l" not in out


def test_run_sh_logs_off_after_an_old_wake(tmp_path):
    now = datetime.now(timezone.utc)
    out = run_sh(tmp_path, json.dumps({"timestamp": _iso(now - timedelta(hours=3)), "window_seconds": 600}))
    assert "DRY: /fake/shutdown.exe /l" in out and "starting" not in out


def test_run_sh_window_comes_from_travelnet(tmp_path):
    now = datetime.now(timezone.utc)
    out = run_sh(tmp_path, json.dumps({"timestamp": _iso(now - timedelta(seconds=400)), "window_seconds": 300}))
    assert "DRY: /fake/shutdown.exe /l" in out


def test_run_sh_logs_off_when_travelnet_is_unreachable_or_unconfigured(tmp_path):
    assert "DRY: /fake/shutdown.exe /l" in run_sh(tmp_path, "")
    assert "DRY: /fake/shutdown.exe /l" in run_sh(tmp_path, json.dumps({"timestamp": None}))
    assert "not set" in run_sh(tmp_path, "{}", env_vars=False)


def test_many_admin_logins_in_one_heartbeat_are_one_push():
    conn = mem_db()
    logins = [{"time": f"2026-12-04T09:0{i}:00Z", "user": "admin", "address": "100.64.0.9"} for i in range(5)]
    row = hb_row(conn, T0, deadline="2026-12-05T09:00:00Z", ssh_logins=logins)
    out, notified = power.plan_notifications(row, T0, pc_reachable=True, silent_minutes=30, include_logins=True)
    assert [t for t, _ in out] == ["🔐 Admin login to the PC"]
    assert "5 SSH logins: admin from 100.64.0.9 (2026-12-04T09:00:00Z to 2026-12-04T09:04:00Z)" in out[0][1]
    power.save_notified(conn, row["id"], notified)
    more = logins + [{"time": "2026-12-04T09:09:00Z", "user": "admin", "address": "100.64.0.9"}]
    row = hb_row(conn, T0, deadline="2026-12-05T09:00:00Z", ssh_logins=more)
    out, _ = power.plan_notifications(row, T0, pc_reachable=True, silent_minutes=30, include_logins=True)
    assert len(out) == 1 and out[0][1].startswith("1 SSH login: ")


def test_guard_does_not_replay_ssh_history_on_its_first_run():
    """The first run must set its position from the newest event and return no logins, before reading any events."""
    ps = (REPO / "pc" / "windows" / "power-guard.ps1").read_text()
    fn = ps[ps.index("function Get-NewSshLogins"):ps.index("try {\n    $cfg = Get-Content")]
    first_run = fn.index("if ($last -le 0)")
    assert first_run < fn.index("-MaxEvents 1000")
    assert "return ,$logins" in fn[first_run:fn.index("-MaxEvents 1000")]


def test_someone_signing_in_at_the_pc_is_pushed_once_per_boot_and_user():
    conn = mem_db()
    row = hb_row(conn, T0, situation="person_signed_in", humans=["Guest user"], deadline=None)
    out, notified = power.plan_notifications(row, T0, pc_reachable=True, silent_minutes=30)
    assert [t for t, _ in out] == ["👤 Someone is using the PC"] and "Guest user" in out[0][1]
    power.save_notified(conn, row["id"], notified)
    row = hb_row(conn, T0 + timedelta(minutes=10), situation="person_signed_in", humans=["Guest user"], deadline=None)
    assert pushes(row, T0 + timedelta(minutes=10))[0] == []                       # same boot, same user: quiet
    row = hb_row(conn, T0, situation="person_signed_in", humans=["Guest user"], deadline=None,
                 boot_time="2026-12-05T08:00:00Z")
    assert pushes(row, T0)[0] == ["👤 Someone is using the PC"]                     # next boot: again


def test_no_sign_in_push_without_a_person_or_from_a_stale_report():
    conn = mem_db()
    assert "👤 Someone is using the PC" not in pushes(hb_row(conn, T0, deadline="2026-12-05T09:00:00Z"), T0)[0]
    row = hb_row(conn, T0, situation="person_signed_in", humans=["Guest user"], deadline=None)
    assert "👤 Someone is using the PC" not in pushes(row, T0 + timedelta(hours=1), pc_reachable=False)[0]


def test_pc_status_reports_polling_and_last_change():
    from compute import ssh
    with patch.object(ssh, "pc_active", True), patch.object(ssh, "pc_changed_at", "2026-12-05T03:07:55Z"), \
            patch.object(ssh, "_poll_thread", None):
        assert ssh.reachability() == {"active": True, "polling": False, "changed_at": "2026-12-05T03:07:55Z"}


AWAY = json.loads((REPO / "pc" / "away_cases.json").read_text())


@pytest.mark.parametrize("case", AWAY["cases"], ids=[c["name"] for c in AWAY["cases"]])
def test_away_rule_matches_the_shared_cases(case):
    r = power.present_humans(now=power.parse(AWAY["now"]), sessions=case["sessions"],
                             locked_since=case["locked_since"], away_minutes=AWAY["away_minutes"])
    assert r == case["expect"]


def test_powershell_away_rule_has_the_same_branches():
    ps = (REPO / "pc" / "windows" / "guard-rule.ps1").read_text()
    for token in ("function Select-PresentHumans", "if (-not $s.locked) { $present += $user; continue }",
                  "($Now - $first).TotalMinutes -ge $AwayMinutes"):
        assert token in ps, token
    guard = (REPO / "pc" / "windows" / "power-guard.ps1").read_text()
    assert 'Name=\'LogonUI.exe\'' in guard and "away = @($people.away)" in guard and '$GuardVersion = "4"' in guard


def test_lease_view_serves_the_away_minutes(api):
    c, *_ = api
    assert c.get("/compute/lease", headers=COMPUTE).json()["away_minutes"] == 120.0


def test_heartbeat_accepts_and_stores_away(api):
    c, conn, *_ = api
    hb = {"mode": "shadow", "situation": "wake", "reason": "hard_limit", "deadline": "2026-12-05T09:30:00Z",
          "humans": [], "away": ["Guest user"]}
    assert c.post("/compute/heartbeat", json=hb, headers=COMPUTE).status_code == 200
    assert json.loads(power.latest(conn)["last_heartbeat_json"])["away"] == ["Guest user"]


# ---- whether the guard acts (shared with pc/windows/guard-rule.ps1 Test-GuardActs) ----------------------

ACTS = json.loads((REPO / "pc" / "act_cases.json").read_text())["cases"]


@pytest.mark.parametrize("case", ACTS, ids=[c["name"] for c in ACTS])
def test_guard_acts_shared_cases(case):
    assert power.guard_acts(case["mode"], {"action": case["action"], "reason": case["reason"]}) is case["expect"]


def test_powershell_guard_acts_on_the_same_rule():
    src = (REPO / "pc" / "windows" / "power-guard.ps1").read_text()
    assert "Test-GuardActs -Mode $mode -Decision $d" in src
    assert '$d.action -eq "shutdown" -and $mode -eq "live"' not in src


def _hb_row(hb, at):
    return {"id": 1, "notified_json": "{}", "last_heartbeat_at": at, "last_heartbeat_json": json.dumps(hb)}


def test_shadow_request_carried_out_pushes_turned_off_not_would_shut_down():
    hb = {"mode": "shadow", "boot_time": "2026-12-04T08:00:00Z", "situation": "not_a_wake",
          "reason": "shutdown_requested", "deadline": "2026-12-04T08:50:00Z", "action": "shutdown", "humans": []}
    out, _ = power.plan_notifications(_hb_row(hb, "2026-12-04T09:00:00Z"), now=T0, pc_reachable=True, silent_minutes=30)
    titles = [t for t, _ in out]
    assert "💻 PC turned off by the power guard" in titles
    assert not any("would shut down" in t for t in titles)


def test_shadow_automatic_decision_still_only_reports():
    hb = {"mode": "shadow", "boot_time": "2026-12-04T07:00:00Z", "situation": "not_a_wake",
          "reason": "grace", "deadline": "2026-12-04T08:00:00Z", "action": "shutdown", "humans": []}
    out, _ = power.plan_notifications(_hb_row(hb, "2026-12-04T09:00:00Z"), now=T0, pc_reachable=True, silent_minutes=30)
    titles = [t for t, _ in out]
    assert "💻 Power guard (shadow): would shut down" in titles and "💻 PC turned off by the power guard" not in titles
