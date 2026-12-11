"""
test_automation_upload.py — POST /upload/shortcut and the versioned store (automation/store.py).

Uses the synthetic fixtures of test_automation_shortcut_file.py; the store root is a tmp_path.
"""
import json
import pathlib
import plistlib
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from automation import store
from upload.shortcut import router as shortcut_router

FIXTURES = pathlib.Path(__file__).parent / "automation" / "fixtures"
SIGNED = (FIXTURES / "signed_medium_lzfse.shortcut").read_bytes()
SIGNED_OTHER_COMPRESSION = (FIXTURES / "signed_medium_zlib.shortcut").read_bytes()   # same workflow, other bytes
SMALL = (FIXTURES / "signed_small_lzfse.shortcut").read_bytes()
SCRIPT = (b"// Variables used by Scriptable.\n// These must be at the very top of the file. Do not edit.\n"
          b"// icon-color: purple; icon-glyph: magic;\nconst w = new ListWidget()\n")


# ── Identity ───────────────────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("filename, name, slug", [
    ("Upload Cash 2.shortcut", "Upload Cash", "upload-cash"),
    ("Upload Cash.shortcut", "Upload Cash", "upload-cash"),
    ("Log Core 3.shortcut", "Log Core", "log-core"),
    ("Upload Light Metrics II.shortcut", "Upload Light Metrics II", "upload-light-metrics-ii"),
    ("Upload Light Metrics I.shortcut", "Upload Light Metrics I", "upload-light-metrics-i"),
    ("Upload Photos (DEPRECATED).shortcut", "Upload Photos (DEPRECATED)", "upload-photos-deprecated"),
    ("TravelNet Widget.js", "TravelNet Widget", "travelnet-widget"),
    ("folder/Toggle Exit Node 2.shortcut", "Toggle Exit Node", "toggle-exit-node"),
])
def test_identity(filename, name, slug):
    assert store.identity(filename) == (name, slug)


@pytest.mark.parametrize("filename", ["", ".shortcut", "???.js", "   .js"])
def test_identity_needs_a_name(filename):
    with pytest.raises(store.AutomationStoreError):
        store.identity(filename)


@pytest.mark.parametrize("value, expected", [(None, None), ("", None), ("1", True), ("0", False), ("true", True),
                                             ("False", False)])
def test_archive_flag(value, expected):
    assert store.parse_archive_flag(value) is expected


def test_archive_flag_rejects_other_values():
    with pytest.raises(store.AutomationStoreError):
        store.parse_archive_flag("maybe")


# ── Store ──────────────────────────────────────────────────────────────────────────────────────────


def test_first_upload_creates_v1_with_icon_and_files(tmp_path):
    r = store.save_upload(SIGNED, "Upload Cash 2.shortcut", None, root=tmp_path)
    assert (r["status"], r["version"], r["slug"], r["archived"]) == ("created", 1, "upload-cash", False)
    folder = tmp_path / "shortcuts" / "upload-cash"
    index = json.loads((folder / "index.json").read_text())
    assert index["icon"] == {"glyph": 59794, "color": 4271458815, "rgba": "#fe9949ff"}
    assert index["versions"][0]["actions"] == 81 and index["versions"][0]["signed"] is True
    assert (folder / "v1.shortcut").read_bytes() == SIGNED
    assert json.loads((folder / "v1.json").read_text())["WFWorkflowIcon"]["WFWorkflowIconGlyphNumber"] == 59794


def test_same_content_in_different_bytes_is_unchanged(tmp_path):
    store.save_upload(SIGNED, "Upload Cash 2.shortcut", None, root=tmp_path)
    r = store.save_upload(SIGNED_OTHER_COMPRESSION, "Upload Cash 3.shortcut", None, root=tmp_path)
    assert (r["status"], r["version"]) == ("unchanged", 1)
    assert not (tmp_path / "shortcuts" / "upload-cash" / "v2.json").exists()


def test_changed_content_makes_the_next_version(tmp_path):
    store.save_upload(SIGNED, "Upload Cash.shortcut", None, root=tmp_path)
    r = store.save_upload(SMALL, "Upload Cash 2.shortcut", None, root=tmp_path)
    assert (r["status"], r["version"]) == ("new_version", 2)
    index = json.loads((tmp_path / "shortcuts" / "upload-cash" / "index.json").read_text())
    assert [v["n"] for v in index["versions"]] == [1, 2]
    assert index["versions"][1]["filename"] == "Upload Cash 2.shortcut"


def test_archive_flag_changes_without_a_new_version(tmp_path):
    store.save_upload(SIGNED, "Annotate Gap.shortcut", None, root=tmp_path)
    r = store.save_upload(SIGNED, "Annotate Gap.shortcut", True, root=tmp_path)
    assert (r["status"], r["version"], r["archived"]) == ("archive_changed", 1, True)
    r = store.save_upload(SIGNED, "Annotate Gap.shortcut", None, root=tmp_path)    # absent: keep the state
    assert (r["status"], r["archived"]) == ("unchanged", True)
    r = store.save_upload(SIGNED, "Annotate Gap.shortcut", False, root=tmp_path)
    assert (r["status"], r["archived"]) == ("archive_changed", False)


def test_first_upload_can_be_archived(tmp_path):
    r = store.save_upload(SIGNED, "Get Logs.shortcut", True, root=tmp_path)
    assert (r["status"], r["archived"]) == ("created", True)


def test_unreadable_shortcut_stores_nothing(tmp_path):
    with pytest.raises(store.AutomationStoreError, match="not a readable shortcut"):
        store.save_upload(SIGNED[:-10], "Upload Cash.shortcut", None, root=tmp_path)
    assert not (tmp_path / "shortcuts" / "upload-cash" / "v1.json").exists()


def test_scriptable_script(tmp_path):
    r = store.save_upload(SCRIPT, "TravelNet Widget.js", None, root=tmp_path)
    assert (r["kind"], r["status"], r["slug"]) == ("scriptable", "created", "travelnet-widget")
    index = json.loads((tmp_path / "scriptable" / "travelnet-widget" / "index.json").read_text())
    assert index["icon"] == {"color_name": "purple", "glyph_name": "magic"}
    # Windows line endings are the same content
    r = store.save_upload(SCRIPT.replace(b"\n", b"\r\n"), "TravelNet Widget 2.js", None, root=tmp_path)
    assert r["status"] == "unchanged"
    r = store.save_upload(SCRIPT + b"w.presentSmall()\n", "TravelNet Widget.js", None, root=tmp_path)
    assert (r["status"], r["version"]) == ("new_version", 2)


def test_js_without_the_scriptable_header_is_refused(tmp_path):
    with pytest.raises(store.AutomationStoreError, match="Scriptable"):
        store.save_upload(b"console.log(1)\n", "x.js", None, root=tmp_path)


def test_list_and_latest(tmp_path):
    store.save_upload(SIGNED, "Upload Cash.shortcut", None, root=tmp_path)
    store.save_upload(SMALL, "Upload Cash.shortcut", None, root=tmp_path)
    store.save_upload(SCRIPT, "TravelNet Widget.js", None, root=tmp_path)
    items = store.list_items(tmp_path)
    assert [(i["kind"], i["slug"]) for i in items] == [("shortcut", "upload-cash"), ("scriptable", "travelnet-widget")]
    latest = store.latest_content(items[0], tmp_path)
    assert latest == json.loads(json.dumps(plistlib.loads((FIXTURES / "expected" / "small.plist").read_bytes())))
    assert store.latest_content(items[1], tmp_path).startswith("// Variables used by Scriptable.")


def test_signed_colour_is_normalised():
    icon = store.icon_of_shortcut({"WFWorkflowIcon": {"WFWorkflowIconStartColor": -43634177,
                                                      "WFWorkflowIconGlyphNumber": 61987}})
    assert icon == {"glyph": 61987, "color": 4251333119, "rgba": "#fd6631ff"}


# ── Endpoint ───────────────────────────────────────────────────────────────────────────────────────


@pytest.fixture
def client(tmp_path):
    app = FastAPI()
    app.include_router(shortcut_router.router, prefix="/upload/shortcut")
    with patch("auth.settings") as s, patch.object(store, "AUTOMATION_DIR", tmp_path), \
            patch.object(store, "BACKUP_DIR", tmp_path / "hdd-backup"):
        s.upload_token = "right-token"
        with TestClient(app) as c:
            c.root = tmp_path
            yield c


AUTH = {"Authorization": "Bearer right-token"}


def post(client, data, filename, archive="0", headers=AUTH):
    form = {} if archive is None else {"archive": archive}
    return client.post("/upload/shortcut", files={"file": (filename, data, "application/octet-stream")},
                       data=form, headers=headers)


def test_endpoint_needs_the_upload_token(client):
    assert post(client, SIGNED, "Upload Cash.shortcut", headers={}).status_code == 401
    assert post(client, SIGNED, "Upload Cash.shortcut", headers={"Authorization": "Bearer nope"}).status_code == 401
    assert not (client.root / "shortcuts").exists()


def test_endpoint_versions_a_shortcut(client):
    r = post(client, SIGNED, "Upload Cash 2.shortcut")
    assert r.status_code == 200 and r.json()["status"] == "created" and r.json()["version"] == 1
    assert post(client, SIGNED_OTHER_COMPRESSION, "Upload Cash 2.shortcut").json()["status"] == "unchanged"
    r = post(client, SMALL, "Upload Cash 2.shortcut", archive="1")
    assert (r.json()["status"], r.json()["version"], r.json()["archived"]) == ("new_version", 2, True)


def test_endpoint_without_archive_field(client):
    assert post(client, SIGNED, "Upload Cash.shortcut", archive=None).json()["archived"] is False


def test_endpoint_refuses_bad_files(client):
    r = post(client, b"not a shortcut at all", "Upload Cash.shortcut")
    assert r.status_code == 400 and "shortcut" in r.json()["detail"]
    assert post(client, b"", "Upload Cash.shortcut").status_code == 400
    assert post(client, SIGNED, "Upload Cash.shortcut", archive="maybe").status_code == 400


def test_endpoint_refuses_oversized_files(client):
    from automation import shortcut_file
    big = b"bplist00" + b"\0" * (shortcut_file.MAX_INPUT_BYTES + 1)
    assert post(client, big, "Upload Cash.shortcut").status_code == 413


def test_endpoint_accepts_a_scriptable_script(client):
    r = post(client, SCRIPT, "TravelNet Widget.js")
    assert r.status_code == 200 and r.json()["kind"] == "scriptable"


def test_route_is_mounted_under_upload():
    src = (pathlib.Path(__file__).parents[1] / "app" / "upload" / "router.py").read_text()
    assert 'include_router(shortcut_router, prefix="/shortcut")' in src


# ── raw copies on the HDD ──────────────────────────────────────────────────────────────────────────


def test_a_new_version_is_copied_to_the_backup_as_uploaded(tmp_path):
    data = (FIXTURES / "signed_small_lzfse.shortcut").read_bytes()
    backup = tmp_path / "hdd"
    first = store.save_upload(data, "Small 2.shortcut", root=tmp_path / "s", backup=backup)
    copy = backup / "shortcuts" / first["slug"] / "v1.shortcut"
    assert copy.read_bytes() == data
    again = store.save_upload(data, "Small.shortcut", root=tmp_path / "s", backup=backup)
    assert again["status"] == "unchanged" and not (copy.parent / "v2.shortcut").exists()


def test_a_failed_backup_copy_does_not_fail_the_upload(tmp_path):
    blocker = tmp_path / "not-a-folder"
    blocker.write_text("x")
    data = (FIXTURES / "signed_small_lzfse.shortcut").read_bytes()
    result = store.save_upload(data, "Small.shortcut", root=tmp_path / "s", backup=blocker)
    assert result["status"] == "created"


def test_the_endpoint_keeps_a_raw_copy(client):
    data = (FIXTURES / "signed_small_lzfse.shortcut").read_bytes()
    r = post(client, data, "Small.shortcut")
    assert r.status_code == 200
    assert (client.root / "hdd-backup" / "shortcuts" / r.json()["slug"] / "v1.shortcut").read_bytes() == data


# ── seed ───────────────────────────────────────────────────────────────────────────────────────────


def test_seed_imports_a_folder_once(tmp_path):
    from automation.seed import seed
    src = tmp_path / "zip"
    (src / "Archive").mkdir(parents=True)
    (src / "__MACOSX" / "Archive").mkdir(parents=True)
    data = (FIXTURES / "signed_small_lzfse.shortcut").read_bytes()
    (src / "Small 2.shortcut").write_bytes(data)
    (src / "Archive" / "Old One.shortcut").write_bytes((FIXTURES / "signed_medium_lzfse.shortcut").read_bytes())
    (src / "__MACOSX" / "Archive" / "._Old One.shortcut").write_bytes(b"junk")
    (src / "Widget.js").write_text("// Variables used by Scriptable.\\n// icon-color: purple; icon-glyph: magic;\\nlet x = 1\\n")
    (src / "notes.txt").write_text("ignored")
    lines = []
    counts = seed(src, root=tmp_path / "store", out=lines.append)
    assert counts == {"created": 3}
    assert any("Old One v1 (archived)" in l for l in lines)
    assert seed(src, root=tmp_path / "store", out=lines.append) == {"unchanged": 3}


def test_seed_reports_a_bad_file(tmp_path):
    from automation.seed import seed
    (tmp_path / "Bad.shortcut").write_bytes(b"not a shortcut at all")
    assert seed(tmp_path, root=tmp_path / "store", out=lambda _: None) == {"refused": 1}
