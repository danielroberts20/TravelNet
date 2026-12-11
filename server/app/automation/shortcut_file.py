"""
automation/shortcut_file.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~
Read an exported iOS Shortcut (`.shortcut`) into its workflow property list, and turn that into stable JSON.

A signed export (iOS 15 and later) is layered:

  1. Apple Encrypted Archive (`AEA1`), profile 0 `hkdf_sha256_hmac__none__ecdsa_p256`: signed, not encrypted.
     Prologue: magic, profile, auth-data length, auth data (a binary plist holding `SigningCertificateChain`),
     a 128-byte signature field, three 32-byte fields (salt and MACs), a 48-byte root header, the first cluster MAC.
     Then clusters: per-segment headers (raw size, stored size, checksum), the next cluster's MAC, the segment MACs,
     and the segment data.
  2. Each segment compressed with the root header's algorithm (LZFSE for shortcuts) unless stored.
  3. An Apple Archive (`AA01`) with one regular file, `Shortcut.wflow`.
  4. A binary property list: the workflow.

An unsigned export is the property list itself, and is accepted as well.

The signature is not verified: anyone can get a signing certificate, so it proves nothing about who made the file. The
segment checksums (SHA-256) are verified, so a damaged upload is rejected rather than half-read.
"""
from __future__ import annotations

import base64
import datetime as _dt
import hashlib
import json
import lzma
import plistlib
import struct
import zlib

from . import lzfse

__all__ = ["ShortcutFormatError", "read_shortcut", "read_signing_info", "to_jsonable", "canonical_json",
           "content_hash", "VOLATILE_KEYS"]

MAX_INPUT_BYTES = 2 * 1024 * 1024          # largest real export seen: 84 KB
MAX_OUTPUT_BYTES = 32 * 1024 * 1024        # decompression-bomb guard

# Keys that change when the same shortcut is merely re-saved on a newer iOS; ignored by content_hash().
VOLATILE_KEYS = frozenset({"WFWorkflowClientVersion", "WFWorkflowClientRelease", "WFWorkflowMinimumClientVersion",
                           "WFWorkflowMinimumClientVersionString"})

_AEA_MAGIC = b"AEA1"
_SIGNATURE_FIELD = 128
_ROOT_HEADER = struct.Struct("<QQIIBB22x")
_CHECKSUM_SIZES = {0: 0, 1: 8, 2: 32}     # none, murmur64, sha256

# Apple Archive / AEA compression algorithm codes (ASCII)
_ALG_NONE, _ALG_LZFSE, _ALG_LZMA, _ALG_ZLIB = ord("-"), ord("e"), ord("x"), ord("z")


class ShortcutFormatError(ValueError):
    """The file is not a shortcut this reader understands. The message says why, without echoing file content."""


# ── AEA container ──────────────────────────────────────────────────────────────────────────────────


def _need(data: bytes, pos: int, n: int, what: str) -> None:
    if n < 0 or pos + n > len(data):
        raise ShortcutFormatError(f"truncated file ({what})")


def _aea_prologue(data: bytes) -> tuple[int, bytes, int]:
    """Return (profile, auth_data, offset of the root header)."""
    _need(data, 0, 12, "header")
    if data[:4] != _AEA_MAGIC:
        raise ShortcutFormatError("not an Apple Encrypted Archive")
    profile_word, auth_len = struct.unpack_from("<II", data, 4)
    profile = profile_word & 0xFFFFFF
    if profile != 0:
        raise ShortcutFormatError(f"unsupported archive profile {profile} (only signed, unencrypted shortcuts)")
    _need(data, 12, auth_len, "auth data")
    auth = data[12:12 + auth_len]
    return profile, auth, 12 + auth_len + _SIGNATURE_FIELD + 3 * 32


def _decompress_segment(alg: int, payload: bytes, raw_size: int) -> bytes:
    if len(payload) == raw_size:          # stored as-is
        return payload
    try:
        if alg == _ALG_LZFSE:
            out = lzfse.decompress(payload, limit=raw_size)
        elif alg == _ALG_ZLIB:
            try:                              # Apple writes a zlib header; accept raw deflate too
                out = zlib.decompress(payload)
            except zlib.error:
                out = zlib.decompress(payload, -15)
        elif alg == _ALG_LZMA:
            out = lzma.decompress(payload)
        elif alg == _ALG_NONE:
            raise ShortcutFormatError("segment size mismatch in an uncompressed archive")
        else:
            raise ShortcutFormatError(f"unsupported compression algorithm {alg!r}")
    except (lzfse.LZFSEError, zlib.error, lzma.LZMAError) as e:
        raise ShortcutFormatError(f"segment does not decompress: {e}") from None
    if len(out) != raw_size:
        raise ShortcutFormatError("segment decompresses to the wrong size")
    return out


def _aea_payload(data: bytes) -> tuple[bytes, bytes]:
    """Return (auth_data, the archive inside)."""
    _, auth, pos = _aea_prologue(data)
    _need(data, pos, _ROOT_HEADER.size + 32, "root header")
    raw_size, container_size, segment_size, per_cluster, alg, cks = _ROOT_HEADER.unpack_from(data, pos)
    if container_size != len(data):
        raise ShortcutFormatError("container size does not match the file")
    if cks not in _CHECKSUM_SIZES:
        raise ShortcutFormatError("unknown checksum algorithm")
    if raw_size > MAX_OUTPUT_BYTES:
        raise ShortcutFormatError("archive is too large once decompressed")
    if not 0 < per_cluster <= 4096 or segment_size == 0:
        raise ShortcutFormatError("bad cluster layout")
    cks_size = _CHECKSUM_SIZES[cks]
    seg_header = struct.Struct(f"<II{cks_size}s")
    pos += _ROOT_HEADER.size + 32         # root header, first cluster MAC

    out = bytearray()
    while len(out) < raw_size:
        _need(data, pos, per_cluster * seg_header.size + 32 + per_cluster * 32, "cluster header")
        segments = [seg_header.unpack_from(data, pos + i * seg_header.size) for i in range(per_cluster)]
        pos += per_cluster * seg_header.size + 32 + per_cluster * 32   # headers, next cluster MAC, segment MACs
        for seg_raw, seg_stored, checksum in segments:
            if seg_raw == 0:
                continue
            if seg_raw > segment_size or len(out) + seg_raw > raw_size:
                raise ShortcutFormatError("segment larger than declared")
            _need(data, pos, seg_stored, "segment data")
            chunk = _decompress_segment(alg, data[pos:pos + seg_stored], seg_raw)
            pos += seg_stored
            if cks == 2 and hashlib.sha256(chunk).digest() != checksum:
                raise ShortcutFormatError("segment checksum mismatch (damaged file)")
            out += chunk
        if not any(s[0] for s in segments):
            raise ShortcutFormatError("empty cluster before the end of the data")
    return auth, bytes(out)


# ── Apple Archive ──────────────────────────────────────────────────────────────────────────────────

_FIXED_SIZES = {"*": 0, "1": 1, "2": 2, "4": 4, "8": 8, "S": 8, "T": 12,
                "F": 4, "G": 20, "H": 32, "I": 48, "J": 64}
_BLOB_SIZES = {"A": 2, "B": 4, "C": 8}


def _apple_archive_entries(data: bytes) -> list[dict]:
    """Parse an `AA01` stream into entries: {"type": "F"/"D"/..., "path": str, "data": bytes}."""
    entries = []
    pos = 0
    while pos < len(data):
        _need(data, pos, 6, "archive entry header")
        if data[pos:pos + 4] != b"AA01":
            raise ShortcutFormatError("not an Apple Archive")
        (hsize,) = struct.unpack_from("<H", data, pos + 4)
        _need(data, pos, hsize, "archive entry header")
        end = pos + hsize
        p = pos + 6
        entry: dict = {"type": None, "path": None, "blobs": []}
        while p < end:
            _need(data, p, 4, "archive field")
            key = data[p:p + 3].decode("ascii", "replace")
            sub = chr(data[p + 3])
            p += 4
            if sub == "P":
                _need(data, p, 2, "archive field")
                (n,) = struct.unpack_from("<H", data, p)
                _need(data, p + 2, n, "archive field")
                value = data[p + 2:p + 2 + n]
                p += 2 + n
                if key == "PAT":
                    entry["path"] = value.decode("utf-8", "replace")
            elif sub in _BLOB_SIZES:
                k = _BLOB_SIZES[sub]
                _need(data, p, k, "archive field")
                size = int.from_bytes(data[p:p + k], "little")
                p += k
                entry["blobs"].append((key, size))
            elif sub in _FIXED_SIZES:
                k = _FIXED_SIZES[sub]
                _need(data, p, k, "archive field")
                if key == "TYP" and k == 1:
                    entry["type"] = chr(data[p])
                p += k
            else:
                raise ShortcutFormatError(f"unknown archive field type {sub!r}")
        if p != end:
            raise ShortcutFormatError("archive header size mismatch")
        pos = end
        entry["data"] = b""
        for key, size in entry.pop("blobs"):
            _need(data, pos, size, "archive data")
            if key == "DAT":
                entry["data"] = data[pos:pos + size]
            pos += size
        entries.append(entry)
    return entries


# ── Public API ─────────────────────────────────────────────────────────────────────────────────────


def _unwrap(data: bytes) -> tuple[bool, bytes, bytes]:
    """Return (signed, auth_data, workflow plist bytes) for a signed or an unsigned export."""
    if not isinstance(data, (bytes, bytearray)):
        raise TypeError("expected bytes")
    data = bytes(data)
    if len(data) > MAX_INPUT_BYTES:
        raise ShortcutFormatError("file is larger than the upload limit")
    if data.startswith(b"bplist00") or data.lstrip().startswith(b"<?xml"):
        return False, b"", data
    auth, archive = _aea_payload(data)
    files = [e for e in _apple_archive_entries(archive) if e["type"] == "F"]
    if len(files) != 1:
        raise ShortcutFormatError(f"expected one file in the archive, found {len(files)}")
    return True, auth, files[0]["data"]


def read_shortcut(data: bytes) -> dict:
    """Decode a `.shortcut` file (signed or unsigned) into the workflow dictionary."""
    _, _, raw = _unwrap(data)
    try:
        workflow = plistlib.loads(raw)
    except Exception as e:  # plistlib raises several types
        raise ShortcutFormatError(f"workflow is not a property list: {type(e).__name__}") from None
    if not isinstance(workflow, dict) or not isinstance(workflow.get("WFWorkflowActions"), list):
        raise ShortcutFormatError("property list is not a shortcut (no WFWorkflowActions)")
    return workflow


def read_signing_info(data: bytes) -> dict:
    """Describe how the export was signed (for display only; nothing is trusted from it)."""
    signed, auth, _ = _unwrap(data)
    if not signed:
        return {"signed": False}
    chain = []
    if auth:
        try:
            chain = plistlib.loads(auth).get("SigningCertificateChain") or []
        except Exception:
            chain = []
    return {"signed": True, "certificates": len(chain)}


def to_jsonable(value):
    """Property-list values to JSON values: bytes become {"$bytes": base64}, dates become ISO strings."""
    if isinstance(value, dict):
        return {str(k): to_jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [to_jsonable(v) for v in value]
    if isinstance(value, (bytes, bytearray)):
        return {"$bytes": base64.b64encode(bytes(value)).decode("ascii")}
    if isinstance(value, _dt.datetime):
        return value.isoformat()
    if isinstance(value, plistlib.UID):
        return {"$uid": value.data}
    return value


def canonical_json(workflow: dict, *, indent: int | None = 2) -> str:
    """Stable JSON for storage and diffs: sorted keys, UTF-8 kept readable."""
    return json.dumps(to_jsonable(workflow), sort_keys=True, ensure_ascii=False, indent=indent)


def content_hash(workflow: dict) -> str:
    """SHA-256 of what the shortcut does and looks like, ignoring the client-version keys."""
    core = {k: v for k, v in workflow.items() if k not in VOLATILE_KEYS}
    return hashlib.sha256(canonical_json(core, indent=None).encode("utf-8")).hexdigest()
