"""
upload/photos/storage.py
~~~~~~~~~~~~~~~~~~~~~~~~
Where stored photos live on disk (PHOTOS_DIR, a bind mount of a folder on the HDD) and how they are written.
Paths in the database are relative to PHOTOS_DIR, content-addressed by the uploaded bytes' SHA-256.
"""

import os
import uuid
from pathlib import Path

import config.general as cfg


class StorageUnavailable(Exception):
    """PHOTOS_DIR is not the mounted HDD folder, so writing would silently fill the SSD."""


def photos_dir() -> Path:
    return Path(cfg.PHOTOS_DIR)


def require_storage() -> Path:
    root = photos_dir()
    if cfg.PHOTOS_REQUIRE_MOUNT and not os.path.ismount(root):
        raise StorageUnavailable(f"{root} is not a mounted volume; refusing to write photos to the system disk")
    if not root.is_dir():
        raise StorageUnavailable(f"{root} does not exist")
    return root


def rel_paths(sha256: str, taken_at: str) -> tuple[str, str]:
    """('2026/09/ab12cd34ef567890.jpg', 'thumbs/2026/09/ab12cd34ef567890.jpg') for a photo taken at `taken_at` (UTC ISO)."""
    year, month = taken_at[:4], taken_at[5:7]
    name = f"{sha256[:16]}.jpg"
    return f"{year}/{month}/{name}", f"thumbs/{year}/{month}/{name}"


def resolve(rel: str) -> Path:
    """Absolute path for a stored relative path; refuses anything that escapes PHOTOS_DIR."""
    root = photos_dir().resolve()
    p = (root / rel).resolve()
    if root != p and root not in p.parents:
        raise ValueError(f"path escapes the photos directory: {rel!r}")
    return p


def write_bytes(rel: str, data: bytes) -> None:
    """Atomic write: a half-written file is never visible under its final name."""
    dest = resolve(rel)
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(f".{dest.name}.{uuid.uuid4().hex}.tmp")
    try:
        tmp.write_bytes(data)
        os.replace(tmp, dest)
    finally:
        tmp.unlink(missing_ok=True)


def remove(rel: str | None) -> None:
    if rel:
        resolve(rel).unlink(missing_ok=True)
