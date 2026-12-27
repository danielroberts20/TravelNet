"""
compute/ssh.py
~~~~~~~~~~~~~~
SSH client helpers and Wake-on-LAN utilities for the remote compute (PC) node.

Provides:
  - ssh_run()       — execute a command on the remote host in a daemon thread
  - wake_pc()       — send a WoL magic packet and start SSH polling
  - shutdown_now()  — shut the PC down over WSL, else Windows OpenSSH; says which route worked
  - is_pc_active()  — check the current SSH reachability state
  - get_last_wol()  — timestamp of the last WoL command sent
"""

import paramiko
import os
import socket
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from datetime import datetime, timedelta, timezone
import time
from config.settings import settings
from notifications import send_notification

import logging
logging.getLogger("paramiko").setLevel(41)

# Global state
pc_active = False
pc_changed_at: str | None = None   # UTC time the poll last saw reachability change (ISO, Z)
_poll_thread: threading.Thread | None = None
_online_since: datetime | None = None   # when the poll last saw the PC come up (for "had been on for ...")


SSH_KEEPALIVE_SECONDS = 15
OFFLINE_AFTER_SECONDS = 60     # the PC must stay unreachable this long before the poll calls it offline


def get_ssh_client() -> paramiko.SSHClient:
    """Connect to the compute host.

    Authentication: the private key at COMPUTE_SSH_KEY_PATH is tried first, then the password
    (paramiko's order), so the key can be rolled out before the password is removed.

    Host key: with COMPUTE_KNOWN_HOSTS_PATH set, only the pinned key is accepted (a changed or
    unknown key raises). Without it the previous trust-on-first-use behaviour is kept.
    """
    client = paramiko.SSHClient()

    known_hosts = settings.compute_known_hosts_path
    if known_hosts and Path(known_hosts).is_file():
        client.load_host_keys(known_hosts)
        client.set_missing_host_key_policy(paramiko.RejectPolicy())
    else:
        client.set_missing_host_key_policy(paramiko.AutoAddPolicy())

    kwargs = dict(
        port=settings.compute_port,
        username=settings.compute_username,
        timeout=5,
        allow_agent=False,
        look_for_keys=False,
    )
    key_path = settings.compute_ssh_key_path
    if key_path and Path(key_path).is_file():
        kwargs["key_filename"] = key_path
    if settings.compute_password:
        kwargs["password"] = settings.compute_password
    if "key_filename" not in kwargs and "password" not in kwargs:
        raise RuntimeError("No SSH credentials for the compute host (set COMPUTE_SSH_KEY_PATH or COMPUTE_PASSWORD)")

    client.connect(settings.compute_host, **kwargs)
    # A connection the PC has closed without us hearing (its network restarting) would otherwise wait out every
    # timeout: a keepalive draws a reset from the far end.
    client.get_transport().set_keepalive(SSH_KEEPALIVE_SECONDS)
    return client


WINDOWS_SHUTDOWN_COMMAND = "shutdown /s /f /t 0"


def windows_route_enabled() -> bool:
    """True when a key for Windows' own OpenSSH service is configured (the route that does not need WSL)."""
    key = settings.compute_windows_key_path
    return isinstance(key, str) and bool(key) and Path(key).is_file()


def get_windows_ssh_client() -> paramiko.SSHClient:
    """Connect to Windows' OpenSSH service (not WSL). Key only; host key pinned when a known_hosts file is set."""
    client = paramiko.SSHClient()
    known_hosts = settings.compute_known_hosts_path
    if known_hosts and Path(known_hosts).is_file():
        client.load_host_keys(known_hosts)
        client.set_missing_host_key_policy(paramiko.RejectPolicy())
    else:
        client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    client.connect(
        settings.compute_host,
        port=settings.compute_windows_port,
        username=settings.compute_windows_username or settings.compute_username,
        key_filename=settings.compute_windows_key_path,
        timeout=5, allow_agent=False, look_for_keys=False,
    )
    return client


def _windows_port_open(timeout: float = 3.0) -> bool:
    try:
        with socket.create_connection((settings.compute_host, settings.compute_windows_port), timeout=timeout):
            return True
    except OSError:
        return False


def ssh_run(command: str, callback=None) -> threading.Thread:
    def _run():
        client = get_ssh_client()
        try:
            _, stdout, stderr = client.exec_command(command, get_pty=True)
            out = stdout.read().decode()
            err = stderr.read().decode()
            if callback:
                callback(out, err)
        finally:
            client.close()

    thread = threading.Thread(target=_run, daemon=True)
    thread.start()
    return thread


def describe_transition(online: bool, now: datetime, *, first_check: bool = False,
                        online_for: timedelta | None = None) -> tuple[str, str]:
    """The push for the PC coming online or going offline, saying why and who asked (compute/events.py). Falls back to
    the plain wording if the database cannot be read: a push must never be lost to a lookup."""
    try:
        from compute import events, power
        from config.general import COMPUTE_GRACE_MINUTES
        from database.connection import get_conn
        with get_conn() as conn:
            row, tz = power.latest(conn), events.trip_tz(conn)
        if online:
            return events.online_message(row, now, tz=tz, first_check=first_check, grace_minutes=float(COMPUTE_GRACE_MINUTES))
        return events.offline_message(row, now, tz=tz, online_for=online_for)
    except Exception:
        logging.getLogger(__name__).exception("PC transition wording failed; sending the plain push")
        return (("💻  PC Online", "✅ Compute service is now available") if online
                else ("💻  PC Offline", "❌ Compute service is no longer available."))


class TransitionTracker:
    """Decides which PC on/off pushes are due, from two readings each poll: `ssh_ok` (a full SSH login works, so the
    compute services are usable) and `up` (any of its ports answers, so the machine is on).

    The PC can be on, and gone again, without SSH ever answering (it boots, runs for a few minutes and is turned off):
    pushes on SSH alone never mentioned that, so "went offline" is also due when the machine was seen up and then both
    ports closed, unless the SSH drop already said so."""

    def __init__(self):
        self.ssh_ok = None
        self.up = None
        self.up_since = None
        self.told_off = False

    def update(self, ssh_ok: bool, up: bool, now: datetime) -> list[dict]:
        """The pushes due now: [{"online": bool, "first_check": bool, "online_for": timedelta | None}]."""
        up = bool(up or ssh_ok)       # a working login proves the machine is on
        due = []
        if ssh_ok != self.ssh_ok:
            if ssh_ok:
                due.append({"online": True, "first_check": self.ssh_ok is None, "online_for": None})
                self.told_off = False
            elif self.ssh_ok is not None:         # SSH dropped: avoid notifying on the first poll if already offline
                due.append({"online": False, "first_check": False,
                            "online_for": (now - self.up_since) if self.up_since else None})
                self.told_off = True
        if up and not self.up:
            self.up_since = self.up_since or now
            if not ssh_ok:
                self.told_off = False
        elif self.up and not up:
            if not self.told_off:
                due.append({"online": False, "first_check": False,
                            "online_for": (now - self.up_since) if self.up_since else None})
            self.up_since, self.told_off = None, False
        self.ssh_ok, self.up = ssh_ok, up
        return due


class Debounce:
    """A reachability reading that turns True at once, and False only after failing for `seconds` without a break.
    The PC drops off the network for up to half a minute now and then without going off."""

    def __init__(self, seconds: float = OFFLINE_AFTER_SECONDS):
        self.hold = timedelta(seconds=seconds)
        self.state: bool | None = None
        self.failing_since: datetime | None = None

    def update(self, ok: bool, now: datetime) -> bool:
        if ok or self.state is None:
            self.state, self.failing_since = ok, None
        elif self.state:
            self.failing_since = self.failing_since or now
            if now - self.failing_since >= self.hold:
                self.state = False
        return self.state


def _poll_ssh(interval: int = 10):
    global pc_active, pc_changed_at
    tracker = TransitionTracker()
    ssh_seen, up_seen = Debounce(), Debounce()

    while True:
        try:
            client = get_ssh_client()
            client.close()
            current_state = True
        except Exception:
            current_state = False
        try:
            up = current_state or bool(probe_ports().get("open"))
        except Exception:
            up = current_state

        now = datetime.now(timezone.utc)
        steady = ssh_seen.update(current_state, now)
        if steady != tracker.ssh_ok:
            pc_changed_at = now.strftime("%Y-%m-%dT%H:%M:%SZ")
        for event in tracker.update(steady, up_seen.update(up, now), now):
            title, body = describe_transition(event["online"], now, first_check=event["first_check"],
                                              online_for=event["online_for"])
            send_notification(title=title, body=body)

        pc_active = current_state
        time.sleep(interval)


def wake_pc():
    global _poll_thread
    # Send magic packet via WoL service on Pi
    import requests
    requests.post(
        f"http://{settings.wol_host}:9000/wake",
        params={"api_key": settings.wol_api_key},
        timeout=5
    )

    with open("/tmp/last_wol_sent", "w") as f:
        f.write(datetime.now(timezone.utc).isoformat())

    # Start polling if not already running
    if _poll_thread is None or not _poll_thread.is_alive():
        _poll_thread = threading.Thread(target=_poll_ssh, daemon=True)
        _poll_thread.start()

    threading.Thread(target=_watch_wake, daemon=True).start()


def _watch_wake(sleep=time.sleep) -> None:
    """After a wake, say so if the PC never becomes reachable (SSH down) instead of failing silently."""
    deadline = time.monotonic() + max(1, int(settings.compute_wake_alert_minutes)) * 60
    while time.monotonic() < deadline:
        if pc_active:
            return
        sleep(10)
    if pc_active:
        return
    if windows_route_enabled() and _windows_port_open():
        body = "Windows is up but WSL/SSH is not answering. Start Ubuntu (WSL) on the PC."
    else:
        body = "The PC did not become reachable after the wake. Check it is plugged in and Wake-on-LAN is on."
    send_notification(title="💻  PC not reachable", body=body)


def is_pc_active() -> bool:
    return pc_active


PROBE_TTL_SECONDS = 1.5       # the Dashboard card asks every couple of seconds; share one probe between askers
PROBE_TIMEOUT_SECONDS = 0.8
_probe_lock = threading.Lock()
_probe: dict = {"at": float("-inf"), "wsl": None, "windows": None}
_probe_recent: list[bool] = []             # the last two "any port open" readings
_probe_stable: dict = {"open": None, "changed_at": None}


def _port_open(host: str, port: int, timeout: float = PROBE_TIMEOUT_SECONDS) -> bool:
    try:
        with socket.create_connection((host, int(port)), timeout=timeout):
            return True
    except (OSError, ValueError, TypeError):
        return False


def probe_ports(clock=time.monotonic) -> dict:
    """A live look at whether the PC's SSH ports answer: {"wsl", "windows", "open", "stable", "changed_at"}.

    Unlike the poll (a full SSH login every 10 s, only after a wake), this is a plain TCP connect, cheap enough for the
    Dashboard card to ask every 2 s, and works after an API restart. Readings are shared for PROBE_TTL_SECONDS. `open`
    is whether either port answered; `stable` is whether the last two readings agree, and `changed_at` (UTC, ISO)
    is when the stable value last flipped, so one dropped packet never flips the card."""
    with _probe_lock:
        now = clock()
        if now - _probe["at"] >= PROBE_TTL_SECONDS:
            ports = {"wsl": settings.compute_port}
            if getattr(settings, "compute_windows_port", None):
                ports["windows"] = settings.compute_windows_port
            with ThreadPoolExecutor(max_workers=len(ports)) as pool:
                futures = {name: pool.submit(_port_open, settings.compute_host, port) for name, port in ports.items()}
                results = {name: f.result() for name, f in futures.items()}
            _probe.update(at=now, wsl=results.get("wsl"), windows=results.get("windows"))
            reading = any(results.values())
            _probe_recent.append(reading)
            del _probe_recent[:-2]
            if len(_probe_recent) == 2 and _probe_recent[0] == _probe_recent[1] and _probe_stable["open"] != reading:
                _probe_stable.update(open=reading, changed_at=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
        return {"wsl": _probe["wsl"], "windows": _probe["windows"],
                "open": any(v for v in (_probe["wsl"], _probe["windows"])),
                "stable": _probe_stable["open"] is not None and _probe_recent[-2:] == [_probe_stable["open"]] * 2,
                "changed_at": _probe_stable["changed_at"]}


def reachability() -> dict:
    """SSH reachability as the poll sees it, plus a live port probe. `polling` is False until the first wake after an
    API start (the poll thread starts on a wake), so `active` False then says nothing; `changed_at` is when it last
    flipped. `probe` is probe_ports(): always live, wake or no wake."""
    out = {"active": pc_active, "polling": bool(_poll_thread and _poll_thread.is_alive()), "changed_at": pc_changed_at}
    try:
        out["probe"] = probe_ports()
    except Exception:
        out["probe"] = None
    return out


WSL_SHUTDOWN_COMMAND = "docker ps -q | xargs -r docker stop; /mnt/c/Windows/System32/shutdown.exe /s /f /t 0"


def shutdown_now() -> dict:
    """Try to shut the PC down straight away and say which route worked.

    WSL first (stops the Docker containers cleanly), then Windows' own OpenSSH service when COMPUTE_WINDOWS_KEY_PATH
    is set (works after a boot that left WSL down; the PC's key for it is locked to the shutdown command). Each
    connection gives up after 5 s, so this returns within about 15 s.

    Returns {"route": "wsl" | "windows" | None, "error": None | short text}. None means neither route worked: the
    request recorded in compute_power is then carried out by the PC's power guard within about 10 minutes.
    """
    global pc_active
    errors = []
    attempts = [("wsl", get_ssh_client, WSL_SHUTDOWN_COMMAND)]
    if windows_route_enabled():
        attempts.append(("windows", get_windows_ssh_client, WINDOWS_SHUTDOWN_COMMAND))
    for route, connect, command in attempts:
        try:
            client = connect()
        except Exception as exc:
            errors.append(f"{route}: {type(exc).__name__}: {exc}".strip())
            continue
        try:
            client.exec_command(command, get_pty=False)
            time.sleep(2)  # give it a moment to fire before closing
        except Exception as exc:  # the connection may drop as Windows goes down; the command was sent
            logging.getLogger(__name__).info("PC shutdown over %s: connection ended (%s)", route, exc)
        finally:
            client.close()
        pc_active = False
        return {"route": route, "error": None}
    if not windows_route_enabled():
        errors.append("windows: not configured (COMPUTE_WINDOWS_KEY_PATH)")
    return {"route": None, "error": "; ".join(errors)[:300]}


def get_last_wol():
    try:
        with open("/tmp/last_wol_sent", "r") as f:
            return f.read().strip()
    except FileNotFoundError:
        return "1970-01-01T00:00:00+00:00"
