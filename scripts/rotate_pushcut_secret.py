#!/usr/bin/env python3
"""Replace the Pushcut webhook secret in every .env that holds it, from your own machine, over SSH.

Pushcut puts the secret inside each webhook URL (api.pushcut.io/<secret>/notifications/<name>), so rotating it means
editing every file that holds a URL. This script does that safely:

  ./scripts/rotate_pushcut_secret.py                  look only: per file, how many URLs and which secret (changes nothing)
  ./scripts/rotate_pushcut_secret.py --apply          ask for the new secret (typed hidden, twice), back each file up,
                                                      replace it, check it, and print what to restart
  ./scripts/rotate_pushcut_secret.py --test           send one test push through the TravelNet warning webhook
  --skip-constellation                                leave the sibling app's file alone

Order for a rotation: 1) regenerate the secret in the Pushcut app; 2) run --apply; 3) restart what it lists; 4) run
--test; 5) update the Shortcuts that embed a URL; 6) delete the backups it names (they hold the old secret).

The new secret travels over SSH on standard input only: never in a command line, a process list, shell history or this
script's output (which shows counts and 8-character fingerprints). Needs SSH aliases for both Pis (TN_MAIN_HOST,
TN_WATCHDOG_HOST override the names `travelnet` and `watchdog`).
"""

import argparse
import base64
import getpass
import os
import shlex
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
REMOTE_SOURCE = HERE / "pushcut_env.py"


def targets(main_host: str, watchdog_host: str, skip_constellation: bool = False):
    """(label, ssh host, .env path) for every file that holds a Pushcut URL."""
    rows = [("TravelNet", main_host, "/home/dan/services/TravelNet/server/.env")]
    if not skip_constellation:
        rows.append(("Constellation (same Pushcut account)", main_host, "/home/dan/services/Constellation/.env"))
    rows.append(("Watchdog", watchdog_host, "/home/dan/watchdog/.env"))
    return rows


def remote_command(mode: str, path: str) -> str:
    """The remote shell command: runs the helper source (sent inline, base64) with the mode and path as arguments."""
    blob = base64.b64encode(REMOTE_SOURCE.read_bytes()).decode()
    return f"python3 -c \"import base64;exec(base64.b64decode('{blob}'))\" {mode} {shlex.quote(path)}"


def run_remote(host: str, mode: str, path: str, secret: str = "", run=subprocess.run):
    return run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", host, remote_command(mode, path)],
               input=secret + "\n", text=True, capture_output=True, timeout=60)


def send_test_push(host: str, env_path: str, run=subprocess.run):
    """POST one test notification to the TravelNet warning webhook, reading its URL on the Pi (the URL never reaches
    this machine or a command line: curl takes it from standard input)."""
    script = (
        f"u=$(grep -E '^WARNING_NOTIFICATION=' {shlex.quote(env_path)} | head -1 | sed -E "
        "'s/^WARNING_NOTIFICATION=//; s/^\"([^\"]*)\".*/\\1/; s/[ #].*$//'); "
        "printf 'url = \"%s\"\\n' \"$u\" | curl -sS -o /dev/null -w 'HTTP %{http_code}\\n' -K - -X POST "
        "-H 'Content-Type: application/json' "
        "-d '{\"title\":\"Pushcut secret rotated\",\"text\":\"Test push from the rotation script\"}'")
    return run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", host, script],
               text=True, capture_output=True, timeout=60)


def ask_new_secret(prompt=getpass.getpass) -> str:
    first = prompt("New Pushcut secret (hidden): ").strip()
    if prompt("Again: ").strip() != first:
        sys.exit("The two entries differ; nothing was changed.")
    return first


def main(argv=None, prompt=getpass.getpass, run=subprocess.run) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--apply", action="store_true", help="replace the secret (default: look only)")
    ap.add_argument("--test", action="store_true", help="send one test push through the TravelNet warning webhook")
    ap.add_argument("--skip-constellation", action="store_true")
    args = ap.parse_args(argv)

    main_host = os.environ.get("TN_MAIN_HOST", "travelnet")
    watchdog_host = os.environ.get("TN_WATCHDOG_HOST", "watchdog")
    rows = targets(main_host, watchdog_host, args.skip_constellation)

    if args.test and not args.apply:
        r = send_test_push(main_host, rows[0][2], run=run)
        print((r.stdout or r.stderr).strip())
        return 0 if "HTTP 200" in (r.stdout or "") else 1

    print("Looking at every file that holds a Pushcut URL (nothing is changed yet):")
    for label, host, path in rows:
        r = run_remote(host, "scan", path, run=run)
        line = (r.stdout or r.stderr or "no answer").strip()
        print(f"  {label:38} {host}:{path}\n    {line}")
        if r.returncode != 0:
            print("Stopping: fix that file (or the SSH access) first, so a rotation is never half done.")
            return 1
    if not args.apply:
        print("\nThat was a look only. Add --apply to rotate.")
        return 0

    secret = ask_new_secret(prompt)
    backups = []
    for label, host, path in rows:
        r = run_remote(host, "apply", path, secret, run=run)
        line = (r.stdout or r.stderr or "no answer").strip()
        print(f"  {label}: {line}")
        if r.returncode != 0:
            print(f"Stopped at {label}. The files before it ARE changed; run --apply again with the same secret to "
                  "finish (files already on the new secret report UNCHANGED).")
            return 1
        if "backup " in line:
            backups.append((host, line.split("backup ", 1)[1]))

    print("\nDone. Now, in order (each its own command). Before recreating the API, put the Watchdog in maintenance")
    print("(see the secrets-and-rotation runbook) so the brief outage is not 'recovered' by a restart.")
    print(f"  ssh {watchdog_host} 'sudo systemctl restart watchdog'")
    print(f"  ssh {main_host} 'cd /home/dan/services/TravelNet/server && docker compose up -d --force-recreate ingest prefect-worker'")
    if not args.skip_constellation:
        print(f"  ssh {main_host} 'cd /home/dan/services/Constellation && docker compose up -d --force-recreate constellation'")
    print("  ./scripts/rotate_pushcut_secret.py --test      # one test push should arrive")
    print("Then update the iPhone Shortcuts and any Healthchecks.io integration that embeds a Pushcut URL.")
    print("When all is well, delete the backups (they hold the OLD secret):")
    for host, b in backups:
        print(f"  ssh {host} 'rm {shlex.quote(b)}'")
    return 0


if __name__ == "__main__":
    sys.exit(main())
