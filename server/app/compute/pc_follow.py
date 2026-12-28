"""Follows the compute PC's logs and prints one JSON object per line.

compute/logs.py sends this file to the PC's WSL over SSH (`python3 -u - <cursors>`): nothing is installed there, so it
must stay standard library only. It only reads. The sources are fixed here; nothing is chosen by the caller.

  training  the output of a training job that is running (the `log` file in its job folder)
  docker    the containers of the `ollama` Compose project (photo descriptions)
  guard     the Windows power guard's log

Messages: {"s": source, "l": line, "t": time or null, "k": cursor name, "c": cursor}, {"drop": cursor name} when a
job has gone, and {"hb": 1} every few seconds so both ends notice a dead connection. The cursors passed back on the next
connection stop lines being sent twice.
"""
import base64
import glob
import json
import os
import queue
import re
import subprocess
import sys
import threading
import time

JOBS = os.environ.get("TN_LOG_JOBS") or os.path.expanduser("~/services/ml/jobs")
GUARD_LOG = os.environ.get("TN_LOG_GUARD") or "/mnt/c/ProgramData/TravelNet/guard/power-guard.log"
DOCKER = os.environ.get("TN_LOG_DOCKER") or "docker"
COMPOSE_PROJECT = "ollama"

TICK_SECONDS = 0.5
HEARTBEAT_SECONDS = 5
DOCKER_SCAN_SECONDS = 3
GUARD_SCAN_SECONDS = 2
TAIL_LINES = 100            # how far back a source seen for the first time starts
MAX_LINE = 2000
MAX_PER_SECOND = 1000       # a runaway log is cut, not relayed; well above every source's backlog together
READ_CHUNK = 65536

_DOCKER_STAMP = re.compile(r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d+Z) ?(.*)$", re.DOTALL)
_ANSI = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")


class Follower:
    def __init__(self, cursors: dict, out):
        self.start = dict(cursors)
        self.out = out
        self.jobs: dict = {}            # name -> [file, offset of complete lines, partial bytes]
        self.containers: dict = {}      # name -> Popen
        self.docker_seen: dict = {}     # name -> last timestamp sent
        self.lines: queue.Queue = queue.Queue(maxsize=2000)
        self.guard_last = cursors.get("guard")
        self.guard_mtime = None
        self.due = {"hb": 0.0, "docker": 0.0, "guard": 0.0}
        self.window, self.sent, self.skipped = 0, 0, 0

    # ── output ───────────────────────────────────────────────────────────────
    def write(self, message: dict) -> None:
        self.out.write(json.dumps(message) + "\n")
        self.out.flush()

    def emit(self, source: str, line: str, t: str = None, key: str = None, cursor=None) -> None:
        self.new_window()
        if self.sent >= MAX_PER_SECOND:
            self.skipped += 1
            return
        self.sent += 1
        message = {"s": source, "l": _ANSI.sub("", line)[:MAX_LINE], "t": t}
        if key:
            message["k"], message["c"] = key, cursor
        self.write(message)

    def new_window(self) -> None:
        second = int(time.monotonic())
        if second != self.window:
            if self.skipped:
                self.write({"s": "pc", "l": f"({self.skipped} lines skipped: too many at once)", "t": None})
            self.window, self.sent, self.skipped = second, 0, 0

    # ── training jobs ────────────────────────────────────────────────────────
    def scan_jobs(self) -> None:
        for folder in glob.glob(os.path.join(JOBS, "tn-ml-*")):
            name = os.path.basename(folder)
            if name in self.jobs:
                continue
            try:
                handle = open(os.path.join(folder, "log"), "rb")
            except OSError:
                continue
            offset = int(self.start.get(f"job:{name}") or 0)
            handle.seek(offset)
            self.jobs[name] = [handle, offset, b""]
            if not offset:
                self.emit("training", f"job {name} started", key=f"job:{name}", cursor=0)
        for name in list(self.jobs):
            # Checked before reading: whatever was written before the folder went is still read through the open file.
            gone = not os.path.exists(os.path.join(JOBS, name, "log"))
            self.read_job(name)
            if gone:
                handle, _, partial = self.jobs.pop(name)
                handle.close()
                if partial:
                    self.emit("training", partial.decode(errors="replace"))
                self.emit("training", f"job {name} finished")
                self.write({"drop": f"job:{name}"})

    def read_job(self, name: str) -> None:
        job = self.jobs[name]
        while True:
            data = job[0].read(READ_CHUNK)
            if not data:
                return
            parts = re.split(rb"(\r\n|\n|\r)", job[2] + data)
            job[2] = parts.pop()                        # not a whole line yet
            for line, end in zip(parts[::2], parts[1::2]):
                job[1] += len(line) + len(end)
                if line.strip():
                    self.emit("training", line.decode(errors="replace"), key=f"job:{name}", cursor=job[1])

    # ── containers ───────────────────────────────────────────────────────────
    def scan_docker(self) -> None:
        try:
            names = subprocess.run(
                [DOCKER, "ps", "--filter", f"label=com.docker.compose.project={COMPOSE_PROJECT}",
                 "--format", "{{.Names}}"], capture_output=True, text=True, timeout=10).stdout.split()
        except (OSError, subprocess.SubprocessError):
            return
        for name in names:
            running = self.containers.get(name)
            if running and running.poll() is None:
                continue
            since = self.docker_seen.get(name) or self.start.get(f"docker:{name}")
            args = ["--since", since] if since else ["--tail", str(TAIL_LINES)]
            proc = subprocess.Popen([DOCKER, "logs", "--follow", "--timestamps", *args, name],
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            self.containers[name] = proc
            threading.Thread(target=self.pump, args=(name, proc, since), daemon=True).start()

    def pump(self, name: str, proc, since: str) -> None:
        for raw in proc.stdout:
            found = _DOCKER_STAMP.match(raw.decode(errors="replace").rstrip("\r\n"))
            stamp, line = found.groups() if found else (None, raw.decode(errors="replace").rstrip("\r\n"))
            if since and stamp and stamp <= since:     # --since includes the line it names
                continue
            if stamp:
                self.docker_seen[name] = stamp
            self.lines.put((name, stamp, line))

    def drain_docker(self) -> None:
        for _ in range(self.lines.qsize()):
            name, stamp, line = self.lines.get()
            self.emit(name, line, t=stamp, key=f"docker:{name}" if stamp else None, cursor=stamp)

    # ── power guard ──────────────────────────────────────────────────────────
    def scan_guard(self) -> None:
        # The guard rewrites the file to trim it, so lines are followed by content, not by position.
        try:
            mtime = os.stat(GUARD_LOG).st_mtime_ns
            if mtime == self.guard_mtime:
                return
            with open(GUARD_LOG, encoding="utf-8-sig", errors="replace") as f:
                lines = [line.rstrip() for line in f if line.strip()]
        except OSError:
            return
        self.guard_mtime = mtime
        if self.guard_last in lines:
            new = lines[len(lines) - lines[::-1].index(self.guard_last):]
        else:
            new = lines[-TAIL_LINES:]
        for line in new:
            self.emit("guard", line, key="guard", cursor=line)
        if new:
            self.guard_last = new[-1]

    # ── loop ─────────────────────────────────────────────────────────────────
    def step(self, now: float) -> None:
        if now >= self.due["docker"]:
            self.due["docker"] = now + DOCKER_SCAN_SECONDS
            self.scan_docker()
        if now >= self.due["guard"]:
            self.due["guard"] = now + GUARD_SCAN_SECONDS
            self.scan_guard()
        self.scan_jobs()
        self.drain_docker()
        self.new_window()
        if now >= self.due["hb"]:
            self.due["hb"] = now + HEARTBEAT_SECONDS
            self.write({"hb": 1})

    def close(self) -> None:
        for proc in self.containers.values():
            proc.kill()


def main(argv: list) -> None:
    cursors = json.loads(base64.b64decode(argv[1])) if len(argv) > 1 else {}
    follower = Follower(cursors, sys.stdout)
    try:
        while True:
            follower.step(time.monotonic())
            time.sleep(TICK_SECONDS)
    except (BrokenPipeError, KeyboardInterrupt):        # TravelNet went away
        pass
    finally:
        follower.close()
        os._exit(0)                                     # nothing to flush to a closed pipe


if __name__ == "__main__":
    main(sys.argv)
