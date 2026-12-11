"""
test_automation_shortcut_file.py — the .shortcut decoder (automation/shortcut_file.py, automation/lzfse.py).

Fixtures (server/tests/automation/fixtures/) are synthetic: made on a Mac with Apple's own tools from invented
workflows, so no real shortcut is committed:

    aa archive -a raw -d <dir with Shortcut.wflow> -o x.aar
    aea encrypt -profile hkdf_sha256_hmac__none__ecdsa_p256 -sign-priv <throwaway P-256 key> -a <alg> [-b 16k] \
        -i x.aar -o <name>.shortcut
    compression_tool -encode -a lzfse -i <data> -o <name>.lzfse

`expected/*.plist` are the workflows that went in. The decoder was also checked by hand (not committed) against
Apple's `aea decrypt` + `aa extract` on the owner's 29 real shortcuts: identical output for all of them.

The container layout that real files never exercise (several clusters, auth data, bad checksums) is covered by
`_build_aea` below, a minimal writer of the same layout.
"""
import hashlib
import json
import pathlib
import plistlib
import struct

import pytest

from automation import lzfse
from automation import shortcut_file as sf

FIXTURES = pathlib.Path(__file__).parent / "automation" / "fixtures"


def _fixture(name: str) -> bytes:
    return (FIXTURES / name).read_bytes()


def _expected(name: str) -> dict:
    return plistlib.loads((FIXTURES / "expected" / name).read_bytes())


# ── LZFSE ──────────────────────────────────────────────────────────────────────────────────────────

STREAMS = json.loads((FIXTURES / "lzfse_streams.json").read_text())


@pytest.mark.parametrize("name", sorted(STREAMS))
def test_lzfse_streams_from_apple_compression_tool(name):
    out = lzfse.decompress(_fixture(f"{name}.lzfse"))
    assert len(out) == STREAMS[name]["size"]
    assert hashlib.sha256(out).hexdigest() == STREAMS[name]["sha256"]


def test_lzfse_streams_cover_every_block_type():
    kinds = {_fixture(f"{name}.lzfse")[:4] for name in STREAMS}
    assert {b"bvx-", b"bvxn", b"bvx2"} <= kinds


def test_lzfse_output_limit():
    with pytest.raises(lzfse.LZFSEError, match="limit"):
        lzfse.decompress(_fixture("text_20000.lzfse"), limit=1000)


def test_lzfse_missing_end_block():
    data = _fixture("text_20000.lzfse")
    assert data.endswith(b"bvx$")
    with pytest.raises(lzfse.LZFSEError):
        lzfse.decompress(data[:-4])


def test_lzfse_unknown_magic():
    with pytest.raises(lzfse.LZFSEError, match="magic"):
        lzfse.decompress(b"nope" + b"\0" * 16)


def test_lzfse_damaged_block_is_an_error_not_garbage():
    data = bytearray(_fixture("text_20000.lzfse"))
    data[len(data) // 2] ^= 0xFF
    with pytest.raises(lzfse.LZFSEError):
        lzfse.decompress(bytes(data))


def test_lzvn_overlapping_match_and_previous_distance():
    # 0xC8: 3 literals, match 4 at distance 3 (overlapping); 0xF2: match 2 at the previous distance; 0x06: end
    stream = bytes([0xC8, 0x03]) + b"abc" + bytes([0xF2, 0x06]) + b"\0" * 7
    assert bytes(lzfse.decompress_lzvn(stream, 9)) == b"abcabcabc"


def test_lzvn_rejects_undefined_opcode():
    with pytest.raises(lzfse.LZFSEError, match="undefined"):
        lzfse.decompress_lzvn(bytes([0x70, 0x06]), 1)


# ── Real-layout fixtures ───────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("name, expected", [
    ("signed_small_lzfse.shortcut", "small.plist"),          # LZVN block inside
    ("signed_medium_lzfse.shortcut", "medium.plist"),        # bvx2 block inside, like real exports
    ("signed_medium_none.shortcut", "medium.plist"),
    ("signed_medium_zlib.shortcut", "medium.plist"),
    ("signed_multisegment_lzfse.shortcut", "multi.plist"),   # three 16 KB segments
    ("unsigned_small.shortcut", "small.plist"),              # a plain plist (older exports)
])
def test_fixture_decodes_to_the_workflow_that_went_in(name, expected):
    assert sf.read_shortcut(_fixture(name)) == _expected(expected)


def test_signing_info():
    assert sf.read_signing_info(_fixture("unsigned_small.shortcut")) == {"signed": False}
    assert sf.read_signing_info(_fixture("signed_small_lzfse.shortcut"))["signed"] is True


def test_damaged_segment_is_rejected():
    data = bytearray(_fixture("signed_medium_lzfse.shortcut"))
    data[-50] ^= 0xFF
    with pytest.raises(sf.ShortcutFormatError):
        sf.read_shortcut(bytes(data))


def test_truncated_file_is_rejected():
    with pytest.raises(sf.ShortcutFormatError):
        sf.read_shortcut(_fixture("signed_medium_lzfse.shortcut")[:-10])


@pytest.mark.parametrize("data", [b"", b"hello", b"AEA1", b"bplist00garbage", b"PK\x03\x04zipfile"])
def test_junk_is_rejected(data):
    with pytest.raises(sf.ShortcutFormatError):
        sf.read_shortcut(data)


def test_plist_without_actions_is_rejected():
    with pytest.raises(sf.ShortcutFormatError, match="WFWorkflowActions"):
        sf.read_shortcut(plistlib.dumps({"hello": "world"}, fmt=plistlib.FMT_BINARY))


def test_oversized_upload_is_rejected():
    with pytest.raises(sf.ShortcutFormatError, match="limit"):
        sf.read_shortcut(b"bplist00" + b"\0" * (sf.MAX_INPUT_BYTES + 1))


# ── Container edge cases, with a minimal writer of the same layout ─────────────────────────────────


def _aa_archive(path: str, data: bytes) -> bytes:
    def entry(fields: bytes, payload: bytes = b"") -> bytes:
        return b"AA01" + struct.pack("<H", 6 + len(fields)) + fields + payload

    root = entry(b"TYP1D" + b"PATP" + struct.pack("<H", 0))
    p = path.encode()
    f = entry(b"TYP1F" + b"PATP" + struct.pack("<H", len(p)) + p + b"MOD2" + struct.pack("<H", 0o644)
              + b"DATB" + struct.pack("<I", len(data)), data)
    return root + f


def _build_aea(raw: bytes, *, segment_size: int, per_cluster: int, auth: bytes = b"", profile: int = 0,
               bad_checksum: bool = False, raw_size: int | None = None) -> bytes:
    segments = [raw[i:i + segment_size] for i in range(0, len(raw), segment_size)]
    body = b""
    for c in range(0, len(segments), per_cluster):
        group = segments[c:c + per_cluster]
        headers = b"".join(
            struct.pack("<II32s", len(s), len(s), b"\0" * 32 if bad_checksum else hashlib.sha256(s).digest())
            for s in group) + b"\0" * 40 * (per_cluster - len(group))
        body += headers + b"\0" * 32 + b"\0" * 32 * per_cluster + b"".join(group)
    prologue = b"AEA1" + struct.pack("<II", profile, len(auth)) + auth + b"\0" * (128 + 96)
    total = len(prologue) + 48 + 32 + len(body)
    root = struct.pack("<QQIIBB22x", len(raw) if raw_size is None else raw_size, total, segment_size, per_cluster,
                       ord("-"), 2)
    return prologue + root + b"\0" * 32 + body


WORKFLOW = {"WFWorkflowActions": [{"WFWorkflowActionIdentifier": "is.workflow.actions.comment",
                                   "WFWorkflowActionParameters": {"WFCommentActionText": "x" * 300}}],
            "WFWorkflowIcon": {"WFWorkflowIconStartColor": 255, "WFWorkflowIconGlyphNumber": 61440}}


def _archive() -> bytes:
    return _aa_archive("Shortcut.wflow", plistlib.dumps(WORKFLOW, fmt=plistlib.FMT_BINARY))


def test_several_clusters_and_auth_data():
    auth = plistlib.dumps({"SigningCertificateChain": [b"a", b"b", b"c"]}, fmt=plistlib.FMT_BINARY)
    data = _build_aea(_archive(), segment_size=64, per_cluster=2, auth=auth)
    assert sf.read_shortcut(data) == WORKFLOW
    assert sf.read_signing_info(data) == {"signed": True, "certificates": 3}


def test_checksum_mismatch_is_rejected():
    data = _build_aea(_archive(), segment_size=64, per_cluster=2, bad_checksum=True)
    with pytest.raises(sf.ShortcutFormatError, match="checksum"):
        sf.read_shortcut(data)


def test_encrypted_profile_is_refused():
    data = _build_aea(_archive(), segment_size=64, per_cluster=2, profile=1)
    with pytest.raises(sf.ShortcutFormatError, match="profile"):
        sf.read_shortcut(data)


def test_declared_size_bomb_is_refused():
    data = _build_aea(_archive(), segment_size=64, per_cluster=2, raw_size=sf.MAX_OUTPUT_BYTES + 1)
    with pytest.raises(sf.ShortcutFormatError, match="too large"):
        sf.read_shortcut(data)


def test_archive_with_two_files_is_refused():
    raw = _archive() + _aa_archive("Other.wflow", b"bplist00")
    with pytest.raises(sf.ShortcutFormatError, match="one file"):
        sf.read_shortcut(_build_aea(raw, segment_size=4096, per_cluster=4))


# ── JSON and hashing ───────────────────────────────────────────────────────────────────────────────


def test_canonical_json_is_stable_and_handles_bytes():
    a = sf.canonical_json({"b": 1, "a": b"\x00\x01"})
    assert a == sf.canonical_json({"a": b"\x00\x01", "b": 1})
    assert json.loads(a) == {"a": {"$bytes": "AAE="}, "b": 1}


def test_content_hash_ignores_client_version_but_not_actions():
    base = dict(WORKFLOW, WFWorkflowClientVersion="4407")
    assert sf.content_hash(base) == sf.content_hash(dict(base, WFWorkflowClientVersion="5114.0.8.3"))
    changed = json.loads(json.dumps(base))
    changed["WFWorkflowActions"][0]["WFWorkflowActionParameters"]["WFCommentActionText"] = "y"
    assert sf.content_hash(base) != sf.content_hash(changed)


def test_content_hash_sees_icon_changes():
    recoloured = json.loads(json.dumps(WORKFLOW))
    recoloured["WFWorkflowIcon"]["WFWorkflowIconStartColor"] = 4282601983
    assert sf.content_hash(WORKFLOW) != sf.content_hash(recoloured)
