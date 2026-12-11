"""Remote half of rotate_pushcut_secret.py: find and replace the Pushcut webhook secret in one .env file.

Pushcut webhook URLs look like https://api.pushcut.io/<secret>/notifications/<name>. This file is both imported by
the tests and sent (as text) to each machine over SSH, where it runs as `python3 -c ... <mode> <path>` with the NEW
secret on standard input (never on the command line, so it does not appear in a process list or shell history).
It prints only counts and short fingerprints, never a secret.

  scan   read the file and report how many URLs it holds and how many distinct secrets (changes nothing)
  apply  back the file up next to itself, replace the one secret, re-read and check
"""

import hashlib
import os
import re
import shutil
import sys
import time

URL = re.compile(r"(api\.pushcut\.io/)([A-Za-z0-9_-]+)(/)")
VALID_SECRET = re.compile(r"[A-Za-z0-9_-]{8,}")


def fingerprint(secret: str) -> str:
    """Eight hex characters of a hash: enough to tell two secrets apart, nothing to rebuild one from."""
    return hashlib.sha256(secret.encode()).hexdigest()[:8]


def scan_text(text: str):
    """(number of Pushcut URLs, sorted distinct secrets)."""
    found = [m.group(2) for m in URL.finditer(text)]
    return len(found), sorted(set(found))


def rewrite_text(text: str, new: str):
    """(new text, number of URLs, changed). One secret is replaced everywhere; zero or several is an error, because
    with several the right one to swap is a guess."""
    count, secrets = scan_text(text)
    if count == 0:
        raise ValueError("no Pushcut URLs in this file")
    if len(secrets) > 1:
        raise ValueError(f"{len(secrets)} different secrets in this file; refusing to guess which to replace")
    if secrets[0] == new:
        return text, count, False
    return URL.sub(lambda m: m.group(1) + new + m.group(3), text), count, True


def main(argv=None, stdin=None) -> int:
    argv = sys.argv if argv is None else argv
    stdin = sys.stdin if stdin is None else stdin
    mode, path = argv[1], argv[2]
    new = stdin.readline().strip()
    with open(path, encoding="utf-8") as f:
        text = f.read()
    try:
        count, secrets = scan_text(text)
        if mode == "scan":
            if count == 0:
                print("NONE no Pushcut URLs")
                return 3
            print(f"OK {count} URL(s), {len(secrets)} distinct secret(s), fp={fingerprint(secrets[0])} len={len(secrets[0])}")
            return 0 if len(secrets) == 1 else 3
        if mode != "apply":
            print(f"ERROR unknown mode {mode!r}")
            return 2
        if not VALID_SECRET.fullmatch(new):
            print("ERROR the new secret must be at least 8 characters of letters, digits, '-' or '_'")
            return 2
        new_text, count, changed = rewrite_text(text, new)
        if not changed:
            print(f"UNCHANGED {count} URL(s) already use the new secret (fp={fingerprint(new)})")
            return 0
        backup = f"{path}.bak-pushcut-{time.strftime('%Y%m%d-%H%M%S')}"
        shutil.copy2(path, backup)
        with open(path, "w", encoding="utf-8") as f:       # in place: keeps the owner and the mode
            f.write(new_text)
        check_count, check_secrets = scan_text(open(path, encoding="utf-8").read())
        if check_count != count or check_secrets != [new]:
            shutil.copy2(backup, path)
            print("ERROR the check after writing failed; the original was put back")
            return 4
        os.chmod(backup, os.stat(path).st_mode & 0o777)
        print(f"CHANGED {count} URL(s), now fp={fingerprint(new)}; backup {backup}")
        return 0
    except ValueError as e:
        print(f"ERROR {e}")
        return 3


if __name__ == "__main__":
    sys.exit(main())
