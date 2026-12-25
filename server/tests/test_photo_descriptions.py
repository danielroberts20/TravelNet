"""Photo descriptions (ml/photos, flow describe-photos): the checks on the model's reply, the table and view, the
selection and location context, the batch and power handling with a fake PC, the push to Trevor, and the schedule.

The privacy rules are the point of most of these: a hidden or deleted photo is never described, stored for Trevor or
sent; a description that may describe a person never reaches Trevor; the PC is only shut down when this run woke it.
"""
import io
import json
import logging
import sqlite3
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from PIL import Image

from database.photos.files import PhotoFilesTable, PHOTOS_VISIBLE_VIEW
from database.photos.table import PhotoMetadataTable
from ml.photos import describe as d
from ml.photos import store, trevor_sync

APP = Path(__file__).resolve().parents[1] / "app"
LOG = logging.getLogger("test")


# ---- pure logic ------------------------------------------------------------------------------------------------

def test_the_prompt_is_the_chosen_wording_with_its_people_and_naming_rules():
    assert d.PROMPT_VERSION == "v8c"
    assert d.PROMPT.startswith("Describe this travel photo for a personal travel journal.")
    assert "Never describe how they are related (not friends, family, a couple or students)." in d.PROMPT
    assert "a wrong name is worse than none" in d.PROMPT
    assert "never copy passwords, network names, codes" in d.PROMPT


def test_v8c_is_v8b_plus_one_rule_and_v8b_is_kept_to_revert_to():
    v8b = (APP / "ml" / "photos" / "prompt_v8b.txt").read_text().strip().splitlines()
    v8c = (APP / "ml" / "photos" / "prompt_v8c.txt").read_text().strip().splitlines()
    assert v8c[:-1] == v8b and v8c[-1].startswith("Text on signs, screens and documents:")


def test_location_line_has_coordinates_place_and_label_and_its_rules():
    line = d.context_line({"lat": 10.12345, "lon": -20.5, "place": "Northside, Testshire, Testland",
                           "label": "Gym"})
    assert "coordinates 10.1235, -20.5; in Northside, Testshire, Testland; at a place the owner calls \"Gym\"" in line
    assert "Never add anything to the description because of it" in line and "how people are related" in line
    assert d.context_line({"lat": None, "lon": None, "place": None, "label": None}) == ""
    assert d.build_prompt({}) == d.PROMPT


def test_place_name_skips_blanks_and_repeats():
    assert d.place_name({"suburb": "Northside", "city": "Northside", "region": "Testshire", "country": "Testland"}) \
        == "Northside, Testshire, Testland"
    assert d.place_name({"locality": "Southbay", "country": "Testland"}) == "Southbay, Testland"
    assert d.place_name({}) is None


@pytest.mark.parametrize("summary, words, opener", [
    ("A person with a backpack is walking past a small cabin.", [], False),
    ("A person wearing glasses walks past a cabin.", ["glasses", "wearing"], False),
    ("Two friends pose in a bar.", ["friends"], False),
    ("A woman stands near the market.", ["woman"], False),
    ("This photo shows a lake.", [], True),
    ("This aerial view captures an airport by the bay.", [], True),
    ("The night market is captured in this photo.", [], True),
    ("This is a scenic view of the coast.", [], True),
    ("The old clock tower stands at the end of the pool.", [], False),
])
def test_problems_find_appearance_relationship_words_and_photo_openers(summary, words, opener):
    found = d.problems({"summary": summary, "keywords": []})
    assert (found["words"], found["opener"]) == (words, opener)


def test_keywords_are_checked_too_and_the_rewrite_request_names_both_fixes():
    found = d.problems({"summary": "This photo shows a bar.", "keywords": ["bar", "friends"]})
    assert found == {"words": ["friends"], "codes": [], "sensitive": False, "opener": True}
    req = d.rewrite_request('{"summary": "x"}', found)
    assert "does not use these words: friends" in req and "does not mention the photo" in req and req.endswith('{"summary": "x"}')


def test_tidy_fixes_group_occasion_and_keywords():
    t = d.tidy({"summary": "  A  bar  ", "place_type": "bar", "group": "small group (3 to 6)",
                "occasion": "possibly a party", "keywords": ["Bar", "bar", " Drinks ", "", *[f"k{i}" for i in range(12)]]})
    assert t["summary"] == "A bar" and t["group"] == "small group" and t["occasion"] == "party"
    assert t["keywords"][:2] == ["bar", "drinks"] and len(t["keywords"]) == 10
    t = d.tidy({"summary": "A coast", "group": "nobody", "occasion": "celebration", "keywords": "coast; ocean"})
    assert t["group"] == "none" and t["occasion"] is None and t["keywords"] == ["coast", "ocean"]


def test_parse_reply_needs_a_summary():
    assert d.parse_reply('{"summary": "A lake"}') == {"summary": "A lake"}
    assert d.parse_reply("not json") is None and d.parse_reply('{"summary": ""}') is None and d.parse_reply("[1]") is None


def test_bursts_skip_photos_seconds_apart_at_the_same_place_only():
    ph = [{"photo_id": 1, "taken_at": "2026-08-14T21:05:00Z", "place_id": 7},
          {"photo_id": 2, "taken_at": "2026-08-14T21:05:02Z", "place_id": 7},    # burst of 1
          {"photo_id": 3, "taken_at": "2026-08-14T21:05:02Z", "place_id": 8},    # other place
          {"photo_id": 4, "taken_at": "2026-08-14T21:05:09Z", "place_id": 7},    # 9 s later
          {"photo_id": 5, "taken_at": None, "place_id": 7}]
    keep, skipped = d.skip_bursts(ph, 3)
    assert [p["photo_id"] for p in keep] == [5, 1, 3, 4] and [p["photo_id"] for p in skipped] == [2]
    keep, skipped = d.skip_bursts(ph[:1], 3, described=[{"photo_id": 9, "taken_at": "2026-08-14T21:04:58Z", "place_id": 7}])
    assert keep == [] and skipped == ph[:1]


@pytest.mark.parametrize("ps, share", [
    ("NAME  ID  SIZE  PROCESSOR  UNTIL\ngemma3:12b-it-qat  c6  8.9 GB  16%/84% CPU/GPU  4 minutes", 0.84),
    ("gemma3:12b-it-qat  c6  6.8 GB  100% CPU  4 minutes", 0.0),
    ("gemma3:12b-it-qat  c6  6.8 GB  100% GPU  4 minutes", 1.0),
    ("NAME  ID  SIZE  PROCESSOR  UNTIL\n", None),
])
def test_gpu_share_reads_ollama_ps(ps, share):
    assert d.gpu_share(ps, "gemma3:12b-it-qat") == share


# ---- table, view and selection -------------------------------------------------------------------------------

@pytest.fixture
def conn(tmp_path):
    path = tmp_path / "t.db"

    def get_conn(*a, **k):
        c = sqlite3.connect(path); c.row_factory = sqlite3.Row
        c.execute("PRAGMA foreign_keys = ON;"); return c

    c = get_conn()
    c.executescript("""
        CREATE TABLE places (id INTEGER PRIMARY KEY, suburb TEXT, city TEXT, locality TEXT, region TEXT, country TEXT);
        CREATE TABLE known_places (id INTEGER PRIMARY KEY, place_id INTEGER, label TEXT, deleted_at TEXT);
        CREATE TABLE ml_runs (id INTEGER PRIMARY KEY, model TEXT, version TEXT, status TEXT, compute_host TEXT,
                              started_at TEXT, finished_at TEXT, params_json TEXT, notes TEXT);
        INSERT INTO places VALUES (7, 'Northside', NULL, NULL, 'Testshire', 'Testland');
        INSERT INTO known_places VALUES (1, 7, 'Gym', NULL);
    """)
    c.commit(); c.close()
    with patch("database.photos.table.get_conn", get_conn):
        PhotoMetadataTable().init()
    with patch("database.photos.files.get_conn", get_conn):
        PhotoFilesTable().init()
        PhotoFilesTable().init()          # re-running init must not fail
    c = get_conn()
    # 1 visible, 2 hidden, 3 deleted, 4 screenshot, 5 visible (later), 6 no stored image
    for i, shot in ((1, 0), (2, 0), (3, 0), (4, 1), (5, 0), (6, 0)):
        c.execute("INSERT INTO photo_metadata (id, file_path, taken_at, local_date, is_screenshot, is_screen_recording,"
                  " is_favourite, filename, latitude, longitude, place_id, media_type) VALUES (?,?,?,?,?,0,0,?,?,?,7,'photo')",
                  (i, f"/p/{i}", f"2026-08-14T21:0{i}:00Z", "2026-08-14", shot, f"IMG_{i}", 10.0, -20.0))
    for pid, path, hidden, deleted in ((1, "a.jpg", 0, None), (2, "b.jpg", 1, None), (3, None, 0, "2026-09-01"),
                                       (4, "d.jpg", 0, None), (5, "e.jpg", 0, None)):
        c.execute("INSERT INTO photo_files (photo_id, sha256, path, hidden, deleted_at) VALUES (?,?,?,?,?)",
                  (pid, f"s{pid}", path, hidden, deleted))
    c.commit()
    yield c
    c.close()


def _fields(summary="A beach with a pier.", group="solo", occasion=None):
    return {"summary": summary, "place_type": "lake", "group": group, "occasion": occasion, "keywords": ["lake"]}


def test_candidates_are_visible_stored_photos_without_a_description(conn):
    assert [p["photo_id"] for p in store.candidates(conn, 10, "v8b")] == [1, 5]
    store.save(conn, 1, "m", "v8b", "ok", fields=_fields())
    assert [p["photo_id"] for p in store.candidates(conn, 10, "v8b")] == [5]
    # a new prompt version applies to new photos only, unless redescribe
    assert [p["photo_id"] for p in store.candidates(conn, 10, "v9")] == [5]
    assert [p["photo_id"] for p in store.candidates(conn, 10, "v9", redescribe=True)] == [1, 5]


def test_context_has_coordinates_place_and_label(conn):
    p = store.candidates(conn, 1, "v8b")[0]
    assert store.context(conn, p) == {"lat": 10.0, "lon": -20.0, "place": "Northside, Testshire, Testland",
                                      "label": "Gym"}


def test_the_view_shows_only_the_current_ok_description_of_a_visible_photo(conn):
    store.save(conn, 1, "m", "v8b", "ok", fields=_fields(occasion="party"))
    store.save(conn, 5, "m", "v8b", "flagged", fields=_fields("Two friends in a bar."))
    store.save(conn, 2, "m", "v8b", "ok", fields=_fields("HIDDEN"))          # cannot happen via candidates; still hidden
    rows = conn.execute(f"SELECT photo_id, description, description_group, description_occasion, description_keywords "
                        f"FROM {PHOTOS_VISIBLE_VIEW} ORDER BY photo_id").fetchall()
    got = {r[0]: tuple(r[1:]) for r in rows}
    assert got[1] == ("A beach with a pier.", "solo", "party", '["lake"]')
    assert got[5] == (None, None, None, None) and 2 not in got


def test_a_new_version_becomes_current_and_the_old_row_stays(conn):
    store.save(conn, 1, "m", "v8b", "ok", fields=_fields("Old text."))
    store.save(conn, 1, "m", "v9", "ok", fields=_fields("New text."))
    assert conn.execute("SELECT description FROM photos_visible WHERE photo_id = 1").fetchone()[0] == "New text."
    assert tuple(conn.execute("SELECT COUNT(*), SUM(is_current) FROM photo_descriptions WHERE photo_id = 1").fetchone()) == (2, 1)


def test_for_trevor_sends_only_visible_ok_rows_with_place(conn):
    store.save(conn, 1, "gemma", "v8b", "ok", fields=_fields())
    store.save(conn, 5, "gemma", "v8b", "flagged", fields=_fields())
    sent = store.for_trevor(conn)
    assert [p["photo_id"] for p in sent] == [1]
    assert sent[0]["town"] is None and sent[0]["country"] == "Testland" and sent[0]["keywords"] == ["lake"]
    assert sent[0]["local_date"] == "2026-08-14" and sent[0]["model"] == "gemma"
    conn.execute("UPDATE photo_files SET hidden = 1 WHERE photo_id = 1"); conn.commit()
    assert store.for_trevor(conn) == [] and store.for_trevor(conn, [1]) == []


def test_deleting_the_photo_row_cascades_to_its_descriptions(conn):
    store.save(conn, 1, "m", "v8b", "ok", fields=_fields())
    conn.execute("DELETE FROM photo_metadata WHERE id = 1"); conn.commit()
    assert conn.execute("SELECT COUNT(*) FROM photo_descriptions").fetchone()[0] == 0


# ---- the batch with a fake PC --------------------------------------------------------------------------------

class FakePC:
    def __init__(self, replies, ps="gemma  x  8.9 GB  16%/84% CPU/GPU  4 minutes"):
        self.replies, self.calls, self.ps, self.restarts = list(replies), [], ps, 0
    def chat(self, model, prompt, img=None):
        self.calls.append((prompt, img is not None))
        return self.replies.pop(0)
    def ollama_ps(self):
        return self.ps if not isinstance(self.ps, list) else self.ps.pop(0)
    def restart_ollama(self):
        self.restarts += 1


def J(**kw):
    return json.dumps({"summary": "A beach with a pier.", "place_type": "lake", "group": "solo",
                       "occasion": None, "keywords": ["lake"], **kw})


def test_describe_one_rewrites_once_and_keeps_the_first_draft():
    from scheduled_tasks.describe_photos import describe_one
    pc = FakePC([J(summary="A person wearing glasses near a cabin."), J(summary="A person near a small cabin.")])
    r = describe_one(pc, "gemma", "prompt", "img")
    assert r["status"] == "ok" and r["rewritten"] and r["fields"]["summary"] == "A person near a small cabin."
    assert r["flagged"] == ["glasses", "wearing"] and "wearing glasses" in r["first_draft"]
    assert pc.calls[1][1] is False                      # the rewrite is text only: no image sent again


def test_describe_one_flags_what_the_rewrite_did_not_fix_and_reports_bad_replies():
    from scheduled_tasks.describe_photos import describe_one
    r = describe_one(FakePC([J(summary="Two friends in a bar."), J(summary="Two friends in a bar.")]), "g", "p", "i")
    assert r["status"] == "flagged" and r["still_flagged"] == ["friends"]
    r = describe_one(FakePC(["sorry, I cannot"]), "g", "p", "i")
    assert r["status"] == "error" and "not a JSON" in r["error"]
    r = describe_one(FakePC([J()]), "g", "p", "i")
    assert r["status"] == "ok" and not r["rewritten"] and r["first_draft"] is None


def test_gpu_check_restarts_ollama_once_then_gives_up():
    from scheduled_tasks.describe_photos import check_gpu
    from ml.photos.pc_client import PcError
    pc = FakePC([J(), J()], ps=["gemma  x  6.8 GB  100% CPU", "gemma  x  8.9 GB  16%/84% CPU/GPU"])
    assert check_gpu(pc, "gemma", 0.5, LOG) == 0.84 and pc.restarts == 1
    pc = FakePC([J(), J()], ps=["gemma  x  6.8 GB  100% CPU", "gemma  x  6.8 GB  100% CPU"])
    with pytest.raises(PcError):
        check_gpu(pc, "gemma", 0.5, LOG)
    assert pc.restarts == 1


def _jpeg(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    Image.new("RGB", (1600, 1200), (30, 90, 200)).save(path, "JPEG")


def test_batch_describes_saves_and_skips_bursts(conn, tmp_path):
    from scheduled_tasks.describe_photos import describe_batch
    conn.execute("UPDATE photo_metadata SET taken_at = '2026-08-14T21:01:02Z' WHERE id = 5"); conn.commit()  # 2 s after 1
    _jpeg(tmp_path / "a.jpg"); _jpeg(tmp_path / "e.jpg")
    pc = FakePC([J()])
    r = describe_batch(conn, pc, model="gemma", prompt_version="v8b", limit=10, burst_seconds=3, image_px=1024,
                       photos_dir=tmp_path, redescribe=False, gpu_share=0.84, log=LOG)
    assert r["selected"] == 2 and r["skipped_burst"] == 1 and r["ok"] == 1 and r["ok_ids"] == [1]
    assert 'at a place the owner calls "Gym"' in pc.calls[0][0]           # location line went with the image
    rows = dict(conn.execute("SELECT photo_id, status FROM photo_descriptions").fetchall())
    assert rows == {1: "ok", 5: "skipped_burst"}
    assert store.candidates(conn, 10, "v8b") == []                        # a burst skip is not reconsidered


def test_batch_records_a_missing_file_as_an_error_and_carries_on(conn, tmp_path):
    from scheduled_tasks.describe_photos import describe_batch
    _jpeg(tmp_path / "e.jpg")                                              # a.jpg is missing
    r = describe_batch(conn, FakePC([J()]), model="g", prompt_version="v8b", limit=10, burst_seconds=0, image_px=512,
                       photos_dir=tmp_path, redescribe=False, gpu_share=None, log=LOG)
    assert (r["ok"], r["error"]) == (1, 1)
    assert conn.execute("SELECT status FROM photo_descriptions WHERE photo_id = 1").fetchone()[0] == "error"


def test_image_is_resized_before_it_is_sent(tmp_path):
    from scheduled_tasks.describe_photos import image_b64
    import base64
    _jpeg(tmp_path / "x.jpg")
    im = Image.open(io.BytesIO(base64.b64decode(image_b64(tmp_path / "x.jpg", 1024))))
    assert max(im.size) == 1024


# ---- power: only shut down what this run woke ------------------------------------------------------------------

@pytest.mark.parametrize("woke, lease_reason, other_until, expect_shutdown", [
    (True, "photo descriptions", None, True),
    (False, "photo descriptions", None, False),                     # it was already on: leave it on
    (True, "training run", "2099-01-01T00:00:00Z", False),          # someone set their own lease meanwhile
])
def test_finish_power(woke, lease_reason, other_until, expect_shutdown):
    from compute import pc_job as dp
    row = {"id": 1, "lease_reason": lease_reason, "lease_until": other_until or "2099-01-01T00:00:00Z"}
    with patch.object(dp.power, "latest", return_value=row), patch.object(dp.power, "end_lease") as end, \
         patch.object(dp.power, "request_shutdown") as req, \
         patch("compute.ssh.shutdown_now", return_value={"route": "wsl", "error": None}) as shut:
        out = dp.finish_power(MagicMock(), woke, LOG, reason="photo descriptions", source="photos")
    assert end.called == (lease_reason == "photo descriptions")
    assert shut.called == expect_shutdown and req.called == expect_shutdown
    assert out["shutdown"] == ("wsl" if expect_shutdown else None)


# ---- push to Trevor ------------------------------------------------------------------------------------------

def test_push_posts_to_ingest_photos_and_refuses_an_empty_reconcile():
    resp = MagicMock(status_code=200); resp.json.return_value = {"embedded": 1}
    with patch.object(trevor_sync.httpx, "post", return_value=resp) as post, \
         patch.object(trevor_sync.settings, "trevor_url", "http://trevor:8300"), \
         patch.object(trevor_sync.settings, "trevor_api_key", "k"):
        assert trevor_sync.push([{"photo_id": 1}], reconcile=True) is True
        assert trevor_sync.push([], reconcile=True) is False
    assert post.call_count == 1
    assert post.call_args.args[0] == "http://trevor:8300/ingest/photos"
    assert post.call_args.kwargs["json"] == {"photos": [{"photo_id": 1}], "reconcile": True}
    assert post.call_args.kwargs["headers"] == {"x-api-key": "k"}


def test_hide_and_delete_reconcile_trevor_and_delete_removes_descriptions():
    src = (APP / "upload" / "photos" / "router.py").read_text()
    hide = src[src.index("def hide_photo"):src.index("def delete_photo")]
    delete = src[src.index("def delete_photo"):]
    assert "background_tasks.add_task(reconcile_after_change)" in hide
    assert "background_tasks.add_task(reconcile_after_change)" in delete
    assert 'DELETE FROM photo_descriptions WHERE photo_id = ?' in delete


# ---- schedule and registration ------------------------------------------------------------------------------

def test_describe_photos_is_weekly_in_uk_time_and_registered():
    from config.schedules import FIXED_TIMEZONES, SCHEDULE_CONFIGS
    assert SCHEDULE_CONFIGS["describe-photos"][0] == "5 10 * * 0"
    assert FIXED_TIMEZONES == {"describe-photos": "home"}   # the marker: the home timezone of the current period
    assert SCHEDULE_CONFIGS["sync-photo-descriptions-to-trevor"][0] == "40 4 * * *"
    dep = (APP / "deployments.py").read_text()
    assert '"describe-photos":             describe_photos_flow' in dep
    assert '"sync-photo-descriptions-to-trevor": sync_photo_descriptions_flow' in dep
    assert "resolve_timezone(FIXED_TIMEZONES[name]) if name in FIXED_TIMEZONES else current_tz" in dep
    upd = (APP / "scheduled_tasks" / "update_timezone.py").read_text()
    assert "if deployment.name in FIXED_TIMEZONES:" in upd


def test_the_flow_names_match_their_deployments():
    src = (APP / "scheduled_tasks" / "describe_photos.py").read_text()
    assert '@flow(name="Describe Photos"' in src and '@flow(name="Sync Photo Descriptions To Trevor"' in src
    assert src.count("on_failure=[notify_on_completion], on_crashed=[notify_on_completion]") == 2


# ---- signs, screens and documents (v8c, after the first supervised run on 2026-12-05) --------------------------

@pytest.mark.parametrize("text, codes", [
    ("A door code 48213 on a receipt", ["48213"]),
    ("Network bluepelican7 and pass sunny2026x", ["bluepelican7", "sunny2026x"]),
    ("A Boeing 747 and a 1776 date stone", []),
    ("A 10-minute walk", []),
])
def test_code_like_strings_are_found(text, codes):
    assert d.problems({"summary": text, "keywords": []})["codes"] == codes


def test_signs_and_documents_and_clothing_are_caught():
    assert d.problems({"summary": "A Wi-Fi sign at a reception desk.", "keywords": []})["sensitive"] is True
    assert d.problems({"summary": "A receipt taped to a door.", "keywords": []})["sensitive"] is True
    assert d.problems({"summary": "A lake at dusk.", "keywords": []})["sensitive"] is False
    assert d.problems({"summary": "Part of their clothing is visible.", "keywords": []})["words"] == ["clothing"]
    assert d.needs_rewrite(d.problems({"summary": "A Wi-Fi sign.", "keywords": []}))


def test_the_backstop_keeps_only_keywords_found_in_the_summary():
    f = {"summary": "A sign showing free Wi-Fi network names and a password at a hostel reception desk.",
         "keywords": ["wifi", "hostel", "password", "reception desk", "bluepelican", "harbourhostels"]}
    assert d.keep_summary_keywords(f)["keywords"] == ["wifi", "hostel", "password", "reception desk"]


def test_a_copied_network_name_is_dropped_even_if_the_rewrite_keeps_it():
    """The 2026-12-05 case, with invented values: a hostel's Wi-Fi sign put its network name into the keywords."""
    from scheduled_tasks.describe_photos import describe_one
    copied = J(summary="A sign displaying free Wi-Fi network names and password at a hostel reception desk.",
               keywords=["wifi", "hostel", "password", "reception", "bluepelican"])
    pc = FakePC([copied, copied])                   # the rewrite changes nothing
    r = describe_one(pc, "g", "p", "i")
    assert r["rewritten"] and "sign or document" in r["flagged"]
    assert "bluepelican" not in r["fields"]["keywords"] and r["status"] == "ok"
    assert "names of people" in pc.calls[1][0]          # the rewrite asked for copied private text to go


def test_a_code_that_survives_the_rewrite_is_flagged_and_kept_from_trevor():
    from scheduled_tasks.describe_photos import describe_one
    coded = J(summary="A receipt with door code 48213 taped to a door.", keywords=["receipt", "door"])
    r = describe_one(FakePC([coded, coded]), "g", "p", "i")
    assert r["status"] == "flagged" and r["still_flagged"] == ["48213"]


# ---- bursts when redescribing (the 2026-12-05 bug: two described photos became "bursts of themselves") ---------

def test_a_photo_is_never_a_burst_of_its_own_earlier_row():
    photo = {"photo_id": 672, "taken_at": "2026-06-11T17:33:06Z", "place_id": 7}
    keep, skipped = d.skip_bursts([photo], 3, described=[dict(photo)])     # its own v8b row
    assert keep == [photo] and skipped == []


def test_every_described_neighbour_counts_not_only_the_latest():
    photo = {"photo_id": 1, "taken_at": "2026-06-11T17:33:06Z", "place_id": 7}
    described = [{"photo_id": 2, "taken_at": "2026-06-11T17:33:08Z", "place_id": 7},     # 2 s after: a burst
                 {"photo_id": 3, "taken_at": "2026-06-11T17:40:00Z", "place_id": 7}]     # later, far away
    assert d.skip_bursts([photo], 3, described=described) == ([], [photo])


def test_redescribe_ignores_older_versions_and_rechecks_its_own_burst_skips(conn):
    store.save(conn, 1, "m", "v8b", "ok", fields=_fields())
    store.save(conn, 5, "m", "v8b", "ok", fields=_fields())
    store.save(conn, 1, "m", "v8c", "skipped_burst")                                     # the wrong result
    picked = store.candidates(conn, 10, "v8c", redescribe=True)
    assert [p["photo_id"] for p in picked] == [1, 5]                                    # 1 is re-checked
    assert store.described_near(conn, picked, 3, "v8c") == []                          # old v8b rows do not count
    store.save(conn, 5, "m", "v8c", "ok", fields=_fields())
    assert [p["photo_id"] for p in store.described_near(conn, picked, 3600, "v8c")] == [5]


def test_redescribe_end_to_end_keeps_a_photo_that_was_described_before(conn, tmp_path):
    from scheduled_tasks.describe_photos import describe_batch
    _jpeg(tmp_path / "a.jpg"); _jpeg(tmp_path / "e.jpg")
    store.save(conn, 1, "g", "v8b", "ok", fields=_fields()); store.save(conn, 5, "g", "v8b", "ok", fields=_fields())
    r = describe_batch(conn, FakePC([J(), J()]), model="g", prompt_version="v8c", limit=10, burst_seconds=3,
                       image_px=256, photos_dir=tmp_path, redescribe=True, gpu_share=None, log=LOG)
    assert (r["ok"], r["skipped_burst"]) == (2, 0)


def test_a_queued_photo_is_a_candidate_even_with_a_description_and_saving_clears_the_request(conn):
    store.save(conn, 1, "m", "v8b", "ok", fields=_fields("Old text."))
    assert [p["photo_id"] for p in store.candidates(conn, 10, "v8b")] == [5]
    conn.execute("INSERT INTO photo_redescribe_queue (photo_id) VALUES (1)"); conn.commit()
    assert [p["photo_id"] for p in store.candidates(conn, 10, "v8b")] == [1, 5]
    assert store.queued_ids(conn) == {1}
    store.save(conn, 1, "m", "v8b", "ok", fields=_fields("New text."))
    assert store.queued_ids(conn) == set() and [p["photo_id"] for p in store.candidates(conn, 10, "v8b")] == [5]
    assert conn.execute("SELECT summary FROM photo_descriptions WHERE photo_id = 1 AND is_current = 1").fetchone()[0] == "New text."


def test_a_hidden_photo_asked_for_again_is_still_never_a_candidate(conn):
    conn.execute("INSERT INTO photo_redescribe_queue (photo_id) VALUES (2)"); conn.commit()      # 2 is hidden
    assert 2 not in [p["photo_id"] for p in store.candidates(conn, 10, "v8b")]


def test_batch_never_burst_skips_a_photo_the_owner_asked_for(conn, tmp_path):
    from scheduled_tasks.describe_photos import describe_batch
    conn.execute("UPDATE photo_metadata SET taken_at = '2026-08-14T21:01:02Z' WHERE id = 5")           # 2 s after photo 1
    conn.execute("INSERT INTO photo_redescribe_queue (photo_id) VALUES (5)"); conn.commit()
    _jpeg(tmp_path / "a.jpg"); _jpeg(tmp_path / "e.jpg")
    r = describe_batch(conn, FakePC([J(), J()]), model="gemma", prompt_version="v8b", limit=10, burst_seconds=3, image_px=1024,
                       photos_dir=tmp_path, redescribe=False, gpu_share=0.84, log=LOG)
    assert r["skipped_burst"] == 0 and r["ok"] == 2 and sorted(r["ok_ids"]) == [1, 5]
    assert store.queued_ids(conn) == set()


def test_selection_works_on_a_database_without_the_queue_table(conn):
    conn.execute("DROP TABLE photo_redescribe_queue"); conn.commit()
    assert [p["photo_id"] for p in store.candidates(conn, 10, "v8b")] == [1, 5]
    assert store.queued_ids(conn) == set()
