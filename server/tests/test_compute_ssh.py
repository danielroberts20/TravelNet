# tests/test_compute_ssh.py
#
# get_ssh_client(): key-first authentication with password fallback, and host-key pinning.

from unittest.mock import patch, MagicMock

import paramiko
import pytest

from compute import ssh


@pytest.fixture
def cfg(tmp_path):
    """A settings stand-in; individual tests override fields."""
    key = tmp_path / "compute_id"
    key.write_text("not a real key")
    known = tmp_path / "known_hosts"
    known.write_text("[pc.example]:2222 ssh-ed25519 AAAA\n")
    s = MagicMock()
    s.compute_host, s.compute_port, s.compute_username = "pc.example", 2222, "compute"
    s.compute_password = "pw"
    s.compute_ssh_key_path = str(key)
    s.compute_known_hosts_path = str(known)
    s.key_file, s.known_file = key, known
    return s


def connect(cfg):
    """Run get_ssh_client() with a mocked SSHClient; return (client_mock, connect_kwargs)."""
    with patch.object(ssh, "settings", cfg), patch.object(ssh.paramiko, "SSHClient") as cls:
        ssh.get_ssh_client()
    client = cls.return_value
    return client, client.connect.call_args


def test_key_and_password_are_both_offered_key_first(cfg):
    client, call = connect(cfg)
    assert call.args == ("pc.example",)
    assert call.kwargs["key_filename"] == str(cfg.key_file)
    assert call.kwargs["password"] == "pw"          # paramiko tries the key before the password
    assert call.kwargs["port"] == 2222 and call.kwargs["username"] == "compute"


def test_key_only_after_the_password_is_removed(cfg):
    cfg.compute_password = None
    _, call = connect(cfg)
    assert "password" not in call.kwargs and call.kwargs["key_filename"] == str(cfg.key_file)


def test_password_only_keeps_working_before_the_key_exists(cfg):
    cfg.compute_ssh_key_path = None
    _, call = connect(cfg)
    assert "key_filename" not in call.kwargs and call.kwargs["password"] == "pw"


def test_a_configured_but_missing_key_file_falls_back_to_the_password(cfg):
    cfg.compute_ssh_key_path = "/does/not/exist"
    _, call = connect(cfg)
    assert "key_filename" not in call.kwargs and call.kwargs["password"] == "pw"


def test_no_credentials_at_all_is_a_clear_error_and_never_connects(cfg):
    cfg.compute_password = None
    cfg.compute_ssh_key_path = None
    with patch.object(ssh, "settings", cfg), patch.object(ssh.paramiko, "SSHClient") as cls:
        with pytest.raises(RuntimeError, match="No SSH credentials"):
            ssh.get_ssh_client()
    cls.return_value.connect.assert_not_called()


def test_agent_and_default_key_lookup_are_off(cfg):
    _, call = connect(cfg)
    assert call.kwargs["allow_agent"] is False and call.kwargs["look_for_keys"] is False


def test_pinned_host_key_rejects_unknown_hosts(cfg):
    client, _ = connect(cfg)
    client.load_host_keys.assert_called_once_with(str(cfg.known_file))
    (policy,), _ = client.set_missing_host_key_policy.call_args
    assert isinstance(policy, paramiko.RejectPolicy)


def test_without_known_hosts_the_old_trust_on_first_use_behaviour_remains(cfg):
    cfg.compute_known_hosts_path = None
    client, _ = connect(cfg)
    client.load_host_keys.assert_not_called()
    (policy,), _ = client.set_missing_host_key_policy.call_args
    assert isinstance(policy, paramiko.AutoAddPolicy)


def test_a_known_hosts_path_that_does_not_exist_does_not_pin(cfg):
    cfg.compute_known_hosts_path = "/does/not/exist"
    client, _ = connect(cfg)
    client.load_host_keys.assert_not_called()
    (policy,), _ = client.set_missing_host_key_policy.call_args
    assert isinstance(policy, paramiko.AutoAddPolicy)


# ---- Windows route (shutdown without WSL) and the wake alert ------------------------------------------

@pytest.fixture
def win_cfg(cfg, tmp_path):
    k = tmp_path / "win_id"
    k.write_text("not a real key")
    cfg.compute_windows_key_path = str(k)
    cfg.compute_windows_port = 22
    cfg.compute_windows_username = "dan"
    cfg.compute_wake_alert_minutes = 5
    return cfg


def test_windows_route_is_off_without_a_key(cfg):
    cfg.compute_windows_key_path = None
    with patch.object(ssh, "settings", cfg):
        assert ssh.windows_route_enabled() is False


def test_shutdown_uses_wsl_first_even_when_the_windows_route_is_configured(win_cfg):
    with patch.object(ssh, "settings", win_cfg), patch.object(ssh.paramiko, "SSHClient") as cls, \
         patch.object(ssh.time, "sleep"):
        assert ssh.shutdown_now() == {"route": "wsl", "error": None}
    client = cls.return_value
    assert client.connect.call_count == 1 and client.connect.call_args.kwargs["port"] == 2222
    assert "shutdown.exe" in client.exec_command.call_args.args[0]


def test_shutdown_falls_back_to_windows_ssh_when_wsl_is_unreachable(win_cfg):
    clients = []

    def make(*a, **k):
        c = MagicMock()
        if not clients:
            c.connect.side_effect = OSError("timed out")      # WSL route fails first
        clients.append(c)
        return c

    with patch.object(ssh, "settings", win_cfg), patch.object(ssh.paramiko, "SSHClient", side_effect=make), \
         patch.object(ssh.time, "sleep"):
        assert ssh.shutdown_now() == {"route": "windows", "error": None}
    win = clients[1]
    assert win.connect.call_args.kwargs["port"] == 22 and win.connect.call_args.kwargs["username"] == "dan"
    win.exec_command.assert_called_once_with("shutdown /s /f /t 0", get_pty=False)


def test_shutdown_reports_no_route_when_wsl_is_down_and_windows_is_not_configured(cfg):
    """The 2026-12-05 failure: the route said "sent" while nothing reached the PC. Now it says no route answered."""
    cfg.compute_windows_key_path = None

    def boom(*a, **k):
        c = MagicMock(); c.connect.side_effect = paramiko_error(); return c

    with patch.object(ssh, "settings", cfg), patch.object(ssh.paramiko, "SSHClient", side_effect=boom):
        out = ssh.shutdown_now()
    assert out["route"] is None
    assert "wsl: SSHException" in out["error"] and "windows: not configured" in out["error"]


def test_shutdown_reports_no_route_when_both_routes_fail(win_cfg):
    def boom(*a, **k):
        c = MagicMock(); c.connect.side_effect = OSError("down"); return c

    with patch.object(ssh, "settings", win_cfg), patch.object(ssh.paramiko, "SSHClient", side_effect=boom):
        out = ssh.shutdown_now()
    assert out["route"] is None and "wsl:" in out["error"] and "windows: OSError" in out["error"]


def test_a_connection_dropped_by_the_shutdown_still_counts_as_sent(win_cfg):
    with patch.object(ssh, "settings", win_cfg), patch.object(ssh.paramiko, "SSHClient") as cls, \
         patch.object(ssh.time, "sleep"):
        cls.return_value.exec_command.side_effect = EOFError("closed")
        assert ssh.shutdown_now()["route"] == "wsl"


def paramiko_error():
    return ssh.paramiko.ssh_exception.SSHException("No existing session")


def test_wake_alert_says_windows_is_up_but_wsl_is_not(win_cfg):
    ssh.pc_active = False
    with patch.object(ssh, "settings", win_cfg), patch.object(ssh, "_windows_port_open", return_value=True), \
         patch.object(ssh, "send_notification") as notify:
        # Fast-forward the clock so the deadline passes immediately.
        with patch.object(ssh.time, "monotonic", side_effect=[0, 10_000]):
            ssh._watch_wake(sleep=lambda s: None)
    assert "WSL" in notify.call_args.kwargs["body"]


def test_wake_alert_is_silent_when_the_pc_comes_up(win_cfg):
    ssh.pc_active = True
    try:
        with patch.object(ssh, "settings", win_cfg), patch.object(ssh, "send_notification") as notify:
            ssh._watch_wake(sleep=lambda s: None)
        notify.assert_not_called()
    finally:
        ssh.pc_active = False
