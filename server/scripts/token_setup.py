#!/usr/bin/env python3
"""
token_setup.py — set API tokens in server/.env without ever printing a secret.

Plan: docs plans/NARROW_TOKENS.md. Standard library only; run it on the host, not in a container:

    python3 server/scripts/token_setup.py pin-public-location-key   # before the upload token is ever rotated
    python3 server/scripts/token_setup.py add PHONE_TOKEN HEALTH_TOKEN
    python3 server/scripts/token_setup.py rotate UPLOAD_TOKEN

  pin-public-location-key  Writes PUBLIC_LOCATION_KEY=hex:<the key the API derives from UPLOAD_TOKEN today>, so the public
                           site's offsets stay exactly where they are when the upload token changes. Refuses if the key
                           is already set.
  add NAME...              Appends NAME=<new random token> for each name that is not set yet. Refuses a name that is set.
  rotate NAME...           Replaces each existing NAME with a new random token. UPLOAD_TOKEN is refused until
                           PUBLIC_LOCATION_KEY is set, so a rotation can never move the public offsets.

Only names and outcomes are printed. The file's permissions are kept. Containers read .env when they are created, so
recreate them afterwards (docker compose up -d <service>), and give the new value to whoever holds it: read it in your
own terminal, e.g. `grep '^PHONE_TOKEN=' server/.env`.
"""

import argparse
import hashlib
import hmac
import os
import re
import secrets
import sys
import tempfile
from pathlib import Path

DEFAULT_ENV = Path(__file__).resolve().parents[1] / ".env"
NAME_RE = re.compile(r"^[A-Z][A-Z0-9_]*$")
# Must match public/location.py _key().
LOCATION_CONTEXT = b"travelnet-public-location-v1"


def _parse(raw: str) -> str:
    """A .env value as Docker Compose and python-dotenv read it: a quoted value ends at its closing quote (anything after,
    such as `# comment`, is ignored); an unquoted value ends at ` #`."""
    v = raw.strip()
    if v[:1] in ("\"", "'"):
        end = v.find(v[0], 1)
        return v[1:end] if end != -1 else v[1:]
    return re.split(r"\s+#", v, maxsplit=1)[0].strip()


def _value(lines: list[str], name: str) -> str | None:
    """The value of NAME (last assignment wins, as with python-dotenv); None if absent."""
    found = None
    for line in lines:
        m = re.match(rf"^\s*(?:export\s+)?{re.escape(name)}\s*=(.*)$", line.rstrip("\n"))
        if m:
            found = _parse(m.group(1))
    return found


def _write(path: Path, lines: list[str]) -> None:
    """Write atomically, keeping the original file's mode."""
    mode = path.stat().st_mode & 0o777
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".env.", text=True)
    try:
        with os.fdopen(fd, "w") as f:
            f.write("".join(lines))
        os.chmod(tmp, mode)
        os.replace(tmp, path)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise


def _new_token() -> str:
    return secrets.token_urlsafe(32)


def derived_location_key(upload_token: str) -> bytes:
    return hmac.new(upload_token.encode(), LOCATION_CONTEXT, hashlib.sha256).digest()


def pin_public_location_key(path: Path) -> str:
    lines = path.read_text().splitlines(keepends=True)
    if _value(lines, "PUBLIC_LOCATION_KEY"):
        raise SystemExit("PUBLIC_LOCATION_KEY is already set: nothing changed")
    upload = _value(lines, "UPLOAD_TOKEN")
    if not upload:
        raise SystemExit("UPLOAD_TOKEN is not set: nothing to pin")
    if lines and not lines[-1].endswith("\n"):
        lines[-1] += "\n"
    lines.append(f"PUBLIC_LOCATION_KEY=hex:{derived_location_key(upload).hex()}\n")
    _write(path, lines)
    return "PUBLIC_LOCATION_KEY pinned to the key derived from the current UPLOAD_TOKEN"


def add(path: Path, names: list[str]) -> list[str]:
    lines = path.read_text().splitlines(keepends=True)
    for name in names:
        if _value(lines, name):
            raise SystemExit(f"{name} is already set: nothing changed")
    if lines and not lines[-1].endswith("\n"):
        lines[-1] += "\n"
    for name in names:
        lines.append(f"{name}={_new_token()}\n")
    _write(path, lines)
    return [f"{name} added" for name in names]


def rotate(path: Path, names: list[str]) -> list[str]:
    lines = path.read_text().splitlines(keepends=True)
    for name in names:
        if not _value(lines, name):
            raise SystemExit(f"{name} is not set: use add, nothing changed")
    if "UPLOAD_TOKEN" in names and not _value(lines, "PUBLIC_LOCATION_KEY"):
        raise SystemExit("Pin PUBLIC_LOCATION_KEY first (pin-public-location-key): rotating UPLOAD_TOKEN would move "
                         "every public location. Nothing changed")
    for name in names:
        pat = re.compile(rf"^(\s*(?:export\s+)?{re.escape(name)}\s*=).*$")
        for i, line in enumerate(lines):
            m = pat.match(line.rstrip("\n"))
            if m:
                lines[i] = f"{m.group(1)}{_new_token()}\n"
    _write(path, lines)
    return [f"{name} rotated" for name in names]


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--env", type=Path, default=DEFAULT_ENV, help="the .env file (default: server/.env)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("pin-public-location-key")
    for cmd in ("add", "rotate"):
        p = sub.add_parser(cmd)
        p.add_argument("names", nargs="+")
    args = ap.parse_args(argv)
    if not args.env.is_file():
        raise SystemExit(f"{args.env} not found")
    if args.cmd == "pin-public-location-key":
        print(pin_public_location_key(args.env))
        return 0
    bad = [n for n in args.names if not NAME_RE.match(n)]
    if bad:
        raise SystemExit(f"Not a variable name: {', '.join(bad)}")
    for line in (add if args.cmd == "add" else rotate)(args.env, args.names):
        print(line)
    return 0


if __name__ == "__main__":
    sys.exit(main())
