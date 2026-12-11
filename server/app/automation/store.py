"""
automation/store.py
~~~~~~~~~~~~~~~~~~~
Versioned storage for the phone's automation files: iOS Shortcuts (`.shortcut`) and Scriptable scripts (`.js`).

Layout under AUTOMATION_DIR (`/data/automation`):

    shortcuts/<slug>/index.json       name, slug, archived, icon, versions[...]
    shortcuts/<slug>/v<N>.json        the decoded workflow (canonical JSON)
    shortcuts/<slug>/v<N>.shortcut    the file as uploaded
    scriptable/<slug>/index.json      the same for Scriptable scripts
    scriptable/<slug>/v<N>.js

Each new version received by the endpoint is also copied, as uploaded, to BACKUP_DIR on the HDD
(`/data/backups/uploads/automation/<kind>/<slug>/v<N>.<ext>`), like every other upload's raw copy.

Identity is the file name without its extension and without a trailing space and number, because the Shortcuts app
and iCloud add " 2", " 3" to copies and shortcut files carry no internal id. Roman numerals are kept: "Upload Light
Metrics II" is its own shortcut. A new version is written only when the content hash changes (see
`shortcut_file.content_hash`); re-exports of the same shortcut differ in their bytes because each is re-signed.
"""
from __future__ import annotations

import contextlib
import logging
import fcntl
import hashlib
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path

from config.general import DATA_DIR, UPLOADS_BACKUP_DIR

from . import shortcut_file

AUTOMATION_DIR = DATA_DIR / "automation"
BACKUP_DIR = UPLOADS_BACKUP_DIR / "automation"
logger = logging.getLogger(__name__)
KINDS = {"shortcut": "shortcuts", "scriptable": "scriptable"}

MAX_SCRIPT_BYTES = 512 * 1024
SCRIPTABLE_MARKER = "// Variables used by Scriptable."

_TRAILING_NUMBER = re.compile(r"\s+\d+$")
_EXTENSIONS = (".shortcut", ".wflow", ".plist", ".js")
_SCRIPTABLE_ICON = re.compile(r"icon-color:\s*([\w-]+);\s*icon-glyph:\s*([\w-]+);")

# The icon colour is stored as the Shortcuts app's palette key (WFWorkflowIconStartColor, unsigned 32-bit RGBA). It
# is the legacy gradient colour, not what current iOS and Finder draw (Finder shows #ffd426 as green), so display
# colours and names live with the docs renderer (data/automation/palette.yml in the docs repo), not here.


class AutomationStoreError(ValueError):
    """The upload cannot be stored (the message is safe to return to the client)."""


# ── Identity ───────────────────────────────────────────────────────────────────────────────────────


def identity(filename: str) -> tuple[str, str]:
    """Return (display name, slug) for an uploaded file name."""
    base = Path((filename or "").replace("\\", "/")).name
    for ext in _EXTENSIONS:
        if base.lower().endswith(ext):
            base = base[: -len(ext)]
            break
    name = _TRAILING_NUMBER.sub("", base.strip()).strip()
    slug = re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")
    if not slug:
        raise AutomationStoreError("the file name does not contain a usable name")
    return name, slug


def icon_of_shortcut(workflow: dict) -> dict:
    icon = workflow.get("WFWorkflowIcon") or {}
    color = icon.get("WFWorkflowIconStartColor")
    glyph = icon.get("WFWorkflowIconGlyphNumber")
    out: dict = {"glyph": glyph if isinstance(glyph, int) else None}
    if isinstance(color, int):
        color &= 0xFFFFFFFF          # some exports store it signed
        out.update(color=color, rgba=f"#{color:08x}")
    else:
        out.update(color=None, rgba=None)
    return out


def icon_of_script(text: str) -> dict:
    m = _SCRIPTABLE_ICON.search(text[:1000])
    return {"color_name": m.group(1), "glyph_name": m.group(2)} if m else {"color_name": None, "glyph_name": None}


# ── Files ──────────────────────────────────────────────────────────────────────────────────────────


@contextlib.contextmanager
def _locked(root: Path):
    root.mkdir(parents=True, exist_ok=True)
    with open(root / ".lock", "w") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def _write_atomic(path: Path, data: bytes) -> None:
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_bytes(data)
    os.replace(tmp, path)


def _read_index(folder: Path) -> dict | None:
    p = folder / "index.json"
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else None


def _write_index(folder: Path, index: dict) -> None:
    _write_atomic(folder / "index.json", (json.dumps(index, indent=2, sort_keys=True) + "\n").encode("utf-8"))


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_archive_flag(value) -> bool | None:
    """The form's `archive` field: 1/0, true/false, yes/no; None (absent) keeps the current state."""
    if value is None or (isinstance(value, str) and not value.strip()):
        return None
    v = str(value).strip().lower()
    if v in ("1", "true", "yes", "on"):
        return True
    if v in ("0", "false", "no", "off"):
        return False
    raise AutomationStoreError("archive must be 1 or 0")


# ── Saving ─────────────────────────────────────────────────────────────────────────────────────────


def _save(kind: str, name: str, slug: str, sha256: str, files: dict[str, bytes], extra: dict,
          archive: bool | None, filename: str, root: Path | None = None) -> dict:
    """Store a new version if the content changed. `files` maps a suffix (".json") to bytes for v<N><suffix>."""
    root = (root or AUTOMATION_DIR)
    folder = root / KINDS[kind] / slug
    with _locked(root):
        folder.mkdir(parents=True, exist_ok=True)
        index = _read_index(folder)
        now = _now()
        if index is None:
            index = {"kind": kind, "name": name, "slug": slug, "archived": bool(archive), "created_at": now,
                     "versions": []}
        latest = index["versions"][-1] if index["versions"] else None
        archive_changed = archive is not None and archive != index.get("archived", False)
        if archive is not None:
            index["archived"] = archive
        index["name"] = name
        index["last_seen_at"] = now

        if latest and latest["sha256"] == sha256:
            status = "archive_changed" if archive_changed else "unchanged"
            version = latest["n"]
        else:
            version = (latest["n"] + 1) if latest else 1
            for suffix, data in files.items():
                _write_atomic(folder / f"v{version}{suffix}", data)
            index["versions"].append({"n": version, "sha256": sha256, "uploaded_at": now,
                                      "filename": Path(filename or "").name, **extra.get("version", {})})
            index.update(extra.get("index", {}))
            status = "created" if version == 1 else "new_version"
        _write_index(folder, index)
    return {"status": status, "kind": kind, "name": name, "slug": slug, "version": version,
            "archived": index["archived"], "sha256": sha256[:12]}


def save_shortcut(data: bytes, filename: str, archive: bool | None = None, root: Path | None = None) -> dict:
    name, slug = identity(filename)
    try:
        workflow = shortcut_file.read_shortcut(data)
    except shortcut_file.ShortcutFormatError as e:
        raise AutomationStoreError(f"not a readable shortcut: {e}") from None
    digest = shortcut_file.content_hash(workflow)
    files = {".json": (shortcut_file.canonical_json(workflow) + "\n").encode("utf-8"), ".shortcut": data}
    extra = {
        "index": {"icon": icon_of_shortcut(workflow)},
        "version": {"client": str(workflow.get("WFWorkflowClientVersion", "")),
                    "actions": len(workflow.get("WFWorkflowActions", [])),
                    "signed": shortcut_file.read_signing_info(data)["signed"]},
    }
    return _save("shortcut", name, slug, digest, files, extra, archive, filename, root)


def save_scriptable(data: bytes, filename: str, archive: bool | None = None, root: Path | None = None) -> dict:
    name, slug = identity(filename)
    if len(data) > MAX_SCRIPT_BYTES:
        raise AutomationStoreError("script is larger than the upload limit")
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        raise AutomationStoreError("script is not UTF-8 text") from None
    if not text.lstrip("﻿").startswith(SCRIPTABLE_MARKER):
        raise AutomationStoreError("not a Scriptable script (no Scriptable header)")
    normalised = text.replace("\r\n", "\n")
    digest = hashlib.sha256(normalised.encode("utf-8")).hexdigest()
    extra = {"index": {"icon": icon_of_script(normalised)}, "version": {"lines": normalised.count("\n") + 1}}
    return _save("scriptable", name, slug, digest, {".js": normalised.encode("utf-8")}, extra, archive, filename,
                 root)


def save_upload(data: bytes, filename: str, archive: bool | None = None, root: Path | None = None,
                backup: Path | None = None) -> dict:
    """Store a `.shortcut` or a Scriptable `.js` file, deciding by its name and content. With `backup`, a new
    version is also copied there as uploaded; a failed copy is logged and does not fail the upload."""
    if not data:
        raise AutomationStoreError("empty file")
    if (filename or "").lower().endswith(".js") or data.lstrip(b"\xef\xbb\xbf").startswith(b"//"):
        result = save_scriptable(data, filename, archive, root)
    else:
        result = save_shortcut(data, filename, archive, root)
    if backup and result["status"] in ("created", "new_version"):
        ext = ".js" if result["kind"] == "scriptable" else ".shortcut"
        dest = backup / KINDS[result["kind"]] / result["slug"] / f"v{result['version']}{ext}"
        try:
            dest.parent.mkdir(parents=True, exist_ok=True)
            _write_atomic(dest, data)
        except OSError as e:
            logger.warning("Automation upload: raw copy to the backup folder failed: %s", e)
    return result


# ── Reading ────────────────────────────────────────────────────────────────────────────────────────


def list_items(root: Path | None = None) -> list[dict]:
    """Every stored item's index, shortcuts first, by name."""
    root = root or AUTOMATION_DIR
    items = []
    for kind, folder in KINDS.items():
        base = root / folder
        if not base.exists():
            continue
        for sub in sorted(base.iterdir()):
            index = _read_index(sub) if sub.is_dir() else None
            if index:
                items.append(index)
    return sorted(items, key=lambda i: (i["kind"] != "shortcut", i["name"].lower()))


def latest_content(item: dict, root: Path | None = None) -> dict | str:
    """The latest version's decoded workflow (shortcut) or text (Scriptable)."""
    root = root or AUTOMATION_DIR
    n = item["versions"][-1]["n"]
    folder = root / KINDS[item["kind"]] / item["slug"]
    if item["kind"] == "shortcut":
        return json.loads((folder / f"v{n}.json").read_text(encoding="utf-8"))
    return (folder / f"v{n}.js").read_text(encoding="utf-8")
