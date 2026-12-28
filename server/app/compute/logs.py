"""The compute PC's logs, collected on the Pi.

While the PC answers over SSH, one connection runs compute/pc_follow.py there and its lines are redacted and kept in
DATA_DIR/compute_logs, so they can still be read once the PC is off. It never wakes the PC: it only connects when the
SSH port already answers. Runs as one thread in the API process.
"""
import base64
import json
import logging
import os
import re
import threading
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from pathlib import Path

from config.general import DATA_DIR
from config.settings import settings

logger = logging.getLogger(__name__)

FOLDER = DATA_DIR / "compute_logs"
KEEP_DAYS = 7
MAX_LINES = 5000
IDLE_SECONDS = 3            # between looks at the SSH port while the PC is off
MAX_BACKOFF_SECONDS = 60    # between attempts while the port answers but the follower fails
SILENCE_SECONDS = 30        # the follower sends a heartbeat every 5 s
_SCRIPT = Path(__file__).with_name("pc_follow.py")

_SECRET_PATTERNS = [
    (re.compile(r"(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=-]{8,}"), r"\1 [redacted]"),
    (re.compile(r"(?i)([A-Za-z0-9_-]*(?:token|api[_-]?key|apikey|password|passwd|secret)[A-Za-z0-9_-]*[\"']?\s*[=:]\s*[\"']?)"
                r"(?!\[redacted\])[^\s\"'&,;}]{4,}"), r"\1[redacted]"),
    (re.compile(r"\b(sk|ghp|gho|ghs|ghu|github_pat|tskey|whsec|hf)[-_][A-Za-z0-9_-]{16,}"), "[redacted]"),
    (re.compile(r"(://[^/\s:@]+:)[^/\s@]+@"), r"\1[redacted]@"),
]


def _own_secrets() -> list[str]:
    """Every token, key and password TravelNet is configured with, longest first (not the paths to key files)."""
    values = {v for k, v in settings.model_dump().items()
              if isinstance(v, str) and len(v) >= 8 and not k.endswith("_path")
              and re.search(r"token|key|password|secret", k)}
    return sorted(values, key=len, reverse=True)


def redact(line: str, secrets: list[str]) -> str:
    for value in secrets:
        line = line.replace(value, "[redacted]")
    for pattern, replacement in _SECRET_PATTERNS:
        line = pattern.sub(replacement, line)
    return line


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class LogStore:
    """The kept lines (memory, mirrored to lines.jsonl) and what the follower needs to carry on (state.json)."""

    def __init__(self, folder: Path = FOLDER, *, keep_days: int = KEEP_DAYS, max_lines: int = MAX_LINES):
        self.folder, self.keep, self.max_lines = folder, timedelta(days=keep_days), max_lines
        self.lock = threading.Lock()
        self.lines: deque = deque(maxlen=max_lines)
        self.state = {"cursors": {}, "last_seen": None}
        self.connected = False
        self.in_file = 0
        self._load()

    def _load(self) -> None:
        try:
            with open(self.folder / "lines.jsonl", encoding="utf-8") as f:
                for row in f:
                    self.in_file += 1
                    try:
                        self.lines.append(json.loads(row))
                    except ValueError:
                        continue                        # a line cut off by a restart
            self.state.update(json.loads((self.folder / "state.json").read_text()))
        except (OSError, ValueError):
            pass

    def add(self, entries: list[tuple[str, str, str | None]], now: datetime | None = None) -> None:
        """entries: (source, line, time or None)."""
        now = now or datetime.now(timezone.utc)
        with self.lock:
            n = self.lines[-1]["n"] if self.lines else int(now.timestamp() * 1000)
            new = []
            for source, line, t in entries:
                n += 1
                new.append({"n": n, "t": t[:19] + "Z" if t else _iso(now), "r": _iso(now), "s": source, "l": line})
            self.lines.extend(new)
            self.folder.mkdir(parents=True, exist_ok=True)
            with open(self.folder / "lines.jsonl", "a", encoding="utf-8") as f:
                f.writelines(json.dumps(e) + "\n" for e in new)
            self.in_file += len(new)
            if self.in_file > self.max_lines * 2:
                self._rewrite()

    def prune(self, now: datetime | None = None) -> None:
        """Drop lines received more than KEEP_DAYS ago."""
        oldest = _iso((now or datetime.now(timezone.utc)) - self.keep)
        with self.lock:
            if self.lines and self.lines[0]["r"] < oldest:
                while self.lines and self.lines[0]["r"] < oldest:
                    self.lines.popleft()
                self._rewrite()

    def _rewrite(self) -> None:
        tmp = self.folder / "lines.jsonl.tmp"
        tmp.write_text("".join(json.dumps(e) + "\n" for e in self.lines), encoding="utf-8")
        os.replace(tmp, self.folder / "lines.jsonl")
        self.in_file = len(self.lines)

    def save_state(self) -> None:
        with self.lock:
            self.folder.mkdir(parents=True, exist_ok=True)
            tmp = self.folder / "state.json.tmp"
            tmp.write_text(json.dumps(self.state))
            os.replace(tmp, self.folder / "state.json")

    def view(self, after: int, limit: int) -> dict:
        """The newest `limit` lines for after=0, else the next `limit` after line `after`."""
        with self.lock:
            latest = self.lines[-1]["n"] if self.lines else 0
            reset = after > latest                      # the store was emptied since the caller last asked
            if reset or not after:
                lines = list(self.lines)[-limit:]
            else:
                lines = []
                for entry in reversed(self.lines):
                    if entry["n"] <= after:
                        break
                    lines.append(entry)
                lines = lines[::-1][:limit]
            return {"connected": self.connected, "last_seen": self.state["last_seen"], "reset": reset,
                    "latest": latest, "lines": [{k: e[k] for k in ("n", "t", "s", "l")} for e in lines]}


class Collector:
    def __init__(self, store: LogStore, connect=None):
        from compute.ssh import get_ssh_client
        self.store = store
        self.connect = connect or get_ssh_client
        self.secrets = _own_secrets()

    def handle(self, message: dict) -> None:
        now = datetime.now(timezone.utc)
        self.store.state["last_seen"] = _iso(now)
        cursors = self.store.state["cursors"]
        if "hb" in message:
            self.store.save_state()
            self.store.prune(now)
        elif "drop" in message:
            cursors.pop(message["drop"], None)
        else:
            self.store.add([(str(message["s"]), redact(str(message["l"]), self.secrets), message.get("t"))], now)
            if message.get("k"):
                # The guard's cursor is its last line, kept as sent: it is compared with the file, never shown.
                cursors[message["k"]] = message["c"]

    def follow(self) -> None:
        """One connection, until it ends. Raises when it breaks."""
        client = self.connect()
        try:
            cursors = base64.b64encode(json.dumps(self.store.state["cursors"]).encode()).decode()
            stdin, stdout, stderr = client.exec_command(f"python3 -u - {cursors}", timeout=SILENCE_SECONDS)
            stdin.write(_SCRIPT.read_bytes())
            stdin.channel.shutdown_write()
            for raw in stdout:
                if not self.store.connected:
                    self.store.connected = True
                    self.store.add([("pc", "connected to the PC", None)])
                self.handle(json.loads(raw))
            raise RuntimeError(f"The log follower stopped: {stderr.read().decode(errors='replace')[-200:]}")
        finally:
            client.close()
            if self.store.connected:
                self.store.connected = False
                self.store.add([("pc", "connection to the PC closed", None)])
                self.store.save_state()

    def run(self) -> None:
        from compute.ssh import _port_open
        backoff = IDLE_SECONDS
        while True:
            if _port_open(settings.compute_host, settings.compute_port):
                started = time.monotonic()
                try:
                    self.follow()
                except Exception as exc:
                    logger.debug("PC log follower: %s: %s", type(exc).__name__, exc)
                # A connection that lasted resets the wait; one that fails at once backs off.
                backoff = IDLE_SECONDS if time.monotonic() - started > 60 else min(backoff * 2, MAX_BACKOFF_SECONDS)
            else:
                backoff = IDLE_SECONDS
            time.sleep(backoff)


_store: LogStore | None = None
_thread: threading.Thread | None = None


def store() -> LogStore:
    global _store
    if _store is None:
        _store = LogStore()
    return _store


def start() -> None:
    """Start the collector. Never raises: the API must come up without it."""
    global _thread
    if not settings.compute_host or (_thread and _thread.is_alive()):
        return
    try:
        _thread = threading.Thread(target=Collector(store()).run, name="pc-logs", daemon=True)
        _thread.start()
    except Exception:
        logger.warning("The PC log collector did not start", exc_info=True)
