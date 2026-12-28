"""
compute/pc_job.py
~~~~~~~~~~~~~~~~~
Work on the GPU PC: a session that turns it on and off, a shell on it, and one-off jobs in a container.

  pc_session()  wake the PC if it is off, hold a lease, and at the end shut it down only if this session woke it and
                nobody else holds a lease. One at a time: a second one waits for the first
  PcShell       commands and files over the WSL SSH route (compute/ssh.py). Never the Windows route: its key is locked
                to a shutdown command
  run_job()     send a job folder, run it in a container with no network, bring its out/ folder back, delete the rest
"""
from __future__ import annotations

import fcntl
import hashlib
import io
import logging
import tarfile
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import config.general as cfg
from compute import power

logger = logging.getLogger(__name__)

# pc/ml: mounted into the worker (docker-compose.yml), or in the repository when run outside a container.
_PC_ML = (Path("/pc-ml"), *(p / "pc" / "ml" for p in Path(__file__).resolve().parents))
IMAGE = "travelnet-ml"
JOBS_DIR = "$HOME/services/ml/jobs"
JOB_MEMORY = "8g"
BUILD_TIMEOUT_S = 3600          # the CUDA build of torch is several GB
MAX_OUT_BYTES = 200_000_000
LOCK_FILE = cfg.DATA_DIR / "ml" / "pc_session.lock"
LOCK_WAIT_HOURS = 3


class PcError(RuntimeError):
    pass


class PcUnavailable(PcError):
    """The PC could not be reached, or another job kept it, so nothing was started."""


def _now() -> datetime:
    return datetime.now(timezone.utc)


# ── the session ───────────────────────────────────────────────────────────────

def pc_is_up() -> bool:
    from compute.ssh import get_ssh_client
    try:
        get_ssh_client().close()
        return True
    except Exception:
        return False


def wait_for_ssh(minutes: float, sleep=time.sleep) -> bool:
    deadline = time.monotonic() + minutes * 60
    while time.monotonic() < deadline:
        if pc_is_up():
            return True
        sleep(15)
    return False


def _live_lease(conn, now: datetime) -> dict | None:
    row = power.latest(conn) or {}
    until = power.parse(row.get("lease_until"))
    return row if until and until > now else None


def _wake(conn, source: str, wait_minutes: float, log) -> None:
    from compute.ssh import wake_pc
    power.record_wake(conn, source, _now())
    try:
        wake_pc()
    except OSError as exc:                                  # requests' errors are OSErrors
        raise PcUnavailable(f"The wake request failed ({type(exc).__name__})") from exc
    log.info("Woke the PC; waiting for SSH")
    if not wait_for_ssh(wait_minutes):
        # It may still come up. Ask for a shutdown, unless someone else's lease wants it on. Only the power guard may
        # act on this, never a direct shutdown: the PC may be on, with someone at it, and only its SSH down.
        if not _live_lease(conn, _now()):
            power.request_shutdown(conn, _now(), source)
        raise PcUnavailable("The PC did not answer over SSH after the wake")


@contextmanager
def _one_at_a_time(log, wait_hours: float, sleep=time.sleep):
    """Hold the lock for a PC session. The system frees it when the process ends, however it ends."""
    LOCK_FILE.parent.mkdir(parents=True, exist_ok=True)
    deadline, waiting = time.monotonic() + wait_hours * 3600, False
    with open(LOCK_FILE, "w") as f:
        while True:
            try:
                fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise PcUnavailable(f"Another job was still using the PC after {wait_hours:g} hours") from None
                if not waiting:
                    log.info("Another job is using the PC; waiting for it to finish")
                waiting = True
                sleep(30)
        yield


def finish_power(conn, woke: bool, log, *, reason: str, source: str, previous: dict | None = None) -> dict:
    """End our lease, putting back the one we replaced; shut the PC down only if this session woke it and nobody else
    set a lease meanwhile."""
    row = power.latest(conn) or {}
    ours = row.get("lease_reason") == reason
    if ours:
        if previous and power.parse(previous["lease_until"]) > _now():
            power.restore_lease(conn, previous, _now())
        else:
            power.end_lease(conn, _now())
    other_lease = bool(row.get("lease_until")) and not ours and power.parse(row["lease_until"]) > _now()
    if not woke or other_lease:
        return {"lease_ended": ours, "shutdown": None}
    from compute.ssh import shutdown_now
    power.request_shutdown(conn, _now(), source)        # the power guard carries it out if no SSH route answers
    route = shutdown_now()["route"]
    log.info("Shut the PC down (this run woke it): %s", route or "requested; the power guard will act")
    return {"lease_ended": ours, "shutdown": route or "requested"}


class PcSession:
    def __init__(self, conn, reason: str):
        self.conn, self.reason = conn, reason
        self.power: dict | None = None                      # what finish_power() did, once the session has ended

    def extend(self, hours: float) -> None:
        """Make sure our lease lasts this much longer. A lease someone else set meanwhile is left alone."""
        lease = _live_lease(self.conn, _now())
        if lease and (lease["lease_reason"] != self.reason
                      or power.parse(lease["lease_until"]) >= _now() + timedelta(hours=hours)):
            return
        power.set_lease(self.conn, hours, self.reason, _now(), float(cfg.COMPUTE_LEASE_MAX_HOURS))


@contextmanager
def pc_session(conn, reason: str, *, source: str, hours: float, wait_minutes: float, log=logger,
               lock_wait_hours: float = LOCK_WAIT_HOURS):
    """Raises PcUnavailable, before the body runs, when the PC cannot be reached or another job keeps it. `source` names
    the wake and the shutdown in the pushes (compute/events.py)."""
    with _one_at_a_time(log, lock_wait_hours):
        with _session(conn, reason, source, hours, wait_minutes, log) as session:
            yield session


@contextmanager
def _session(conn, reason: str, source: str, hours: float, wait_minutes: float, log):
    woke = not pc_is_up()
    if woke:
        _wake(conn, source, wait_minutes, log)
    # When the PC was off, a lease left over from before was not keeping it on: there is nothing to put back.
    previous = None if woke else _live_lease(conn, _now())
    if previous and previous["lease_reason"] == reason:
        previous = None
    power.set_lease(conn, hours, reason, _now(), float(cfg.COMPUTE_LEASE_MAX_HOURS))
    session = PcSession(conn, reason)
    try:
        yield session
    finally:
        session.power = finish_power(conn, woke, log, reason=reason, source=source, previous=previous)


# ── the shell ─────────────────────────────────────────────────────────────────

class PcShell:
    """One SSH connection into the PC's WSL."""

    def __init__(self, connect=None):
        from compute.ssh import get_ssh_client
        self._connect = connect or get_ssh_client
        self.client = None

    def __enter__(self):
        self.client = self._connect()
        return self

    def __exit__(self, *exc):
        if self.client:
            self.client.close()

    def run_bytes(self, command: str, timeout: float = 120, stdin: bytes | None = None) -> bytes:
        chan_in, stdout, stderr = self.client.exec_command(command, timeout=timeout)
        if stdin is not None:
            chan_in.write(stdin)
            chan_in.channel.shutdown_write()
        out = stdout.read()
        status = stdout.channel.recv_exit_status()
        if status != 0:
            raise PcError(f"{command.split()[0:3]} exited {status}: {stderr.read().decode(errors='replace')[:200]}")
        return out

    def run(self, command: str, timeout: float = 120, stdin: bytes | None = None) -> str:
        return self.run_bytes(command, timeout, stdin).decode(errors="replace")


# ── one-off jobs ──────────────────────────────────────────────────────────────

def pack(files: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        for name, data in files.items():
            info = tarfile.TarInfo(name)
            info.size, info.mode = len(data), 0o644
            tar.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def unpack(data: bytes) -> dict[str, bytes]:
    """The plain files at the top of the archive's out/ folder. Links, folders and other paths are ignored."""
    out, total = {}, 0
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as tar:
        for member in tar:
            path = Path(member.name)
            if not member.isfile() or len(path.parts) != 2 or path.parts[0] != "out":
                continue
            total += member.size
            if total > MAX_OUT_BYTES:
                raise PcError(f"The job's output is over {MAX_OUT_BYTES} bytes")
            out[path.name] = tar.extractfile(member).read()
    return out


def ensure_image(shell: PcShell, log=logger) -> str:
    """The training image for the current pc/ml files, built on the PC when it is not there yet. Older ones go."""
    folder = next(p for p in _PC_ML if (p / "Dockerfile").is_file())
    files = {p.name: p.read_bytes() for p in sorted(folder.iterdir()) if p.is_file()}
    digest = hashlib.sha256(b"".join(n.encode() + b"\0" + d + b"\0" for n, d in files.items())).hexdigest()[:12]
    tag = f"{IMAGE}:{digest}"
    if shell.run(f"docker image inspect {tag} >/dev/null 2>&1 && echo yes || echo no").strip() == "yes":
        return tag
    log.info("Building %s on the PC", tag)
    shell.run(f'd=$(mktemp -d) && tar xzf - -C "$d" && {{ docker build -q -t {tag} "$d" >"$d/log" 2>&1; s=$?; '
              f'tail -c 200 "$d/log" >&2; rm -rf "$d"; exit $s; }}', timeout=BUILD_TIMEOUT_S, stdin=pack(files))
    shell.run(f"docker images {IMAGE} --format '{{{{.Repository}}}}:{{{{.Tag}}}}' | grep -v '^{tag}$' "
              "| xargs -r docker rmi >/dev/null 2>&1; true")
    return tag


def run_job(shell: PcShell, image: str, files: dict[str, bytes], *, timeout_s: int, gpu: bool = False,
            log=logger) -> dict[str, bytes]:
    """Run the image on a job folder made of `files` and return the files it left in out/. The container has no
    network and can write only to out/. Nothing stays on the PC. The end of its output goes to the log, never into an
    error message: errors are stored, and output may quote data. With `gpu` the container is given the graphics
    card; if docker cannot start it that way, the job runs on the CPU instead."""
    name = f"tn-ml-{uuid.uuid4().hex[:12]}"
    job = f"{JOBS_DIR}/{name}"
    try:
        # Folders left by a run that was cut off go first: nothing may stay on the PC.
        shell.run(f'mkdir -p "{job}/out" && find "{JOBS_DIR}" -mindepth 1 -maxdepth 1 -mmin +720 -exec rm -rf {{}} + '
                  f'&& tar xzf - -C "{job}"', timeout=300, stdin=pack(files))
        def docker_run(cards: str) -> str:
            return shell.run(
                f'timeout -k 30 {int(timeout_s)} docker run --rm --init --name {name} --network none --read-only '
                f'{cards}--tmpfs /tmp --cap-drop ALL --security-opt no-new-privileges --memory {JOB_MEMORY} '
                f'--user "$(id -u):$(id -g)" -v "{job}:/job:ro" -v "{job}/out:/job/out" {image} '
                f'>"{job}/log" 2>&1; echo $?', timeout=timeout_s + 90).strip()

        status = docker_run("--gpus all " if gpu else "")
        if gpu and status == "125":                        # docker itself failed: nothing in the job ran
            log.warning("The PC could not give the job its graphics card; running on the CPU")
            shell.run(f'docker rm -f {name} >/dev/null 2>&1 || true')
            status = docker_run("")
        tail = shell.run(f'tail -c 4000 "{job}/log"')
        if tail.strip():
            log.info("Job output:\n%s", tail)
        if status in ("124", "137"):
            raise PcError(f"The job was stopped (time limit {int(timeout_s)} s, memory limit {JOB_MEMORY})")
        out = unpack(shell.run_bytes(f'tar czf - -C "{job}" out', timeout=300))
        if "result.json" not in out:
            raise PcError(f"The job left no result (exit code {status})")
        return out
    finally:
        try:
            shell.run(f'docker rm -f {name} >/dev/null 2>&1; rm -rf "{job}"')
        except Exception as exc:
            log.warning("Could not clean up %s on the PC (%s)", name, type(exc).__name__)
