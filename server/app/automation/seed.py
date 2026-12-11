"""
automation/seed.py
~~~~~~~~~~~~~~~~~~
One-off import of a folder of exported shortcuts (and Scriptable `.js` files) into the automation store, as if each
had been sent to POST /upload/shortcut. Files in a sub-folder named `Archive` are stored as archived. Running it again
changes nothing (unchanged content is not stored twice).

Run inside the API container after the deploy, with the folder copied under the data mount first:

    docker exec travelnet python -m automation.seed /data/automation-seed

Prints one line per file (status, kind, name, version) and a total; never the file contents.
"""
from __future__ import annotations

import sys
from collections import Counter
from pathlib import Path

from . import store

SUFFIXES = (".shortcut", ".js")


def seed(folder: Path, root: Path | None = None, backup: Path | None = None, out=print) -> Counter:
    counts: Counter = Counter()
    files = sorted(p for p in folder.rglob("*") if p.is_file() and p.suffix in SUFFIXES
                   and "__MACOSX" not in p.parts and not p.name.startswith("._"))
    for path in files:
        archived = "Archive" in path.relative_to(folder).parts[:-1]
        try:
            r = store.save_upload(path.read_bytes(), path.name, archive=archived, root=root, backup=backup)
        except store.AutomationStoreError as e:
            out(f"refused  {path.relative_to(folder)}: {e}")
            counts["refused"] += 1
            continue
        out(f"{r['status']:<15} {r['kind']:<10} {r['name']} v{r['version']}{' (archived)' if r['archived'] else ''}")
        counts[r["status"]] += 1
    out("total: " + ", ".join(f"{k} {n}" for k, n in sorted(counts.items())) if counts else "total: no files")
    return counts


if __name__ == "__main__":
    if len(sys.argv) != 2 or not Path(sys.argv[1]).is_dir():
        sys.exit("usage: python -m automation.seed <folder>")
    result = seed(Path(sys.argv[1]), backup=store.BACKUP_DIR)
    sys.exit(1 if result.get("refused") else 0)
