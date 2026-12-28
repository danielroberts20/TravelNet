"""Dashboard journal management: day cards, day detail, entry edit/delete/export."""
import json
import sqlite3
from datetime import date, datetime
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import config.general as cfg
from auth import require_upload_token
from database.journal import manage
from database.journal.table import JournalTable
from upload.journal import manage as manage_routes

SCHEMA = """
CREATE TABLE places (id INTEGER PRIMARY KEY, city TEXT, locality TEXT);
CREATE TABLE transition_timezone (transitioned_at TEXT, to_tz TEXT, to_offset TEXT);
INSERT INTO transition_timezone VALUES ('2026-09-11T00:00:00Z', 'Australia/Melbourne', '+11:00');
CREATE TABLE daily_summary (date TEXT UNIQUE, utc_start TEXT, utc_end TEXT, timezone TEXT, country TEXT, city TEXT, steps INTEGER, distance_km REAL,
    spend_gbp REAL, transaction_count INTEGER, photo_count INTEGER, temp_max_c REAL, temp_min_c REAL,
    weathercode INTEGER, sleep_hours REAL, was_in_transit INTEGER, distinct_places INTEGER,
    new_places_visited INTEGER, avg_valence REAL, mood_entries INTEGER, travel_phase TEXT, day_label TEXT);
CREATE TABLE location_unified (timestamp TEXT, latitude REAL, longitude REAL, place_id INTEGER);
CREATE VIEW location_unified_clean AS SELECT * FROM location_unified;
CREATE TABLE known_places (id INTEGER PRIMARY KEY, label TEXT, latitude REAL, longitude REAL, place_id INTEGER);
CREATE TABLE place_visits (id INTEGER PRIMARY KEY, known_place_id INTEGER, arrived_at TEXT, departed_at TEXT,
    duration_mins INTEGER, notes TEXT, superseded_by INTEGER);
CREATE TABLE transactions (timestamp TEXT, merchant TEXT, description TEXT, amount REAL, currency TEXT, amount_gbp REAL, category TEXT,
    is_internal INTEGER DEFAULT 0, is_interest INTEGER DEFAULT 0, state TEXT);
CREATE TABLE photo_metadata (id INTEGER PRIMARY KEY, taken_at TEXT, latitude REAL, longitude REAL,
    is_screenshot INTEGER DEFAULT 0, is_screen_recording INTEGER DEFAULT 0);
CREATE TABLE photo_files (photo_id INTEGER PRIMARY KEY, path TEXT, thumb_path TEXT, width INTEGER, height INTEGER,
    hidden INTEGER NOT NULL DEFAULT 0, deleted_at TEXT);
CREATE TABLE flights (origin_city TEXT, destination_city TEXT, origin_iata TEXT, destination_iata TEXT,
    departed_at TEXT, arrived_at TEXT);
"""
TODAY = date(2026, 11, 28)
START = date(2026, 11, 20)


@pytest.fixture
def get_conn(tmp_path):
    path = tmp_path / "t.db"
    c = sqlite3.connect(path); c.executescript(SCHEMA); c.commit(); c.close()

    def _get_conn(*a, **k):
        c = sqlite3.connect(path); c.row_factory = sqlite3.Row
        c.execute("PRAGMA foreign_keys = ON;")
        return c

    with patch("database.journal.table.get_conn", _get_conn):
        JournalTable().init()
    return _get_conn


@pytest.fixture
def conn(get_conn):
    c = get_conn(); yield c; c.close()


def entry(conn, id, written, start=None, end=None, provenance="contemporaneous", text="t", source="quick"):
    start = start or written; end = end or start
    conn.execute("""INSERT INTO journal_entries (id, ts_utc, local_date, source, provenance, text, covers_start,
        covers_end, lag_days) VALUES (?,?,?,?,?,?,?,?,?)""",
        (id, f"{written}T10:00:00Z", written, source, provenance, text, start, end,
         (date.fromisoformat(written) - date.fromisoformat(end)).days if provenance == "retro" else None))
    conn.commit()


def summary(conn, day, **kw):
    cols = {"date": day, "country": "Australia", "city": "Melbourne", "steps": 5000, **kw}
    conn.execute(f"INSERT INTO daily_summary ({','.join(cols)}) VALUES ({','.join('?' * len(cols))})", list(cols.values()))
    conn.commit()


# ---- day cards ---------------------------------------------------------------

def test_gaps_exclude_days_that_count_and_include_weak_coverage(conn):
    entry(conn, "live", "2026-11-22")                                              # counts
    entry(conn, "late", "2026-11-28", start="2026-11-23", provenance="retro")      # 5 days late: does NOT count
    entry(conn, "weekly", "2026-11-28", start="2026-11-25", end="2026-11-26", provenance="retro")  # range: counts
    days = {d["date"]: d for d in manage.list_days(conn, "gaps", TODAY, START, 3)}
    assert "2026-11-22" not in days and "2026-11-25" not in days and "2026-11-26" not in days
    assert "2026-11-23" in days                                                    # weak retro entry still shows
    assert days["2026-11-23"]["entries"][0]["id"] == "late" and days["2026-11-23"]["counted"] is False
    assert "2026-11-28" not in days                                                # today is not over
    assert list(days)[0] == "2026-11-27"                                           # newest first


def test_all_mode_includes_covered_days_with_their_entries(conn):
    entry(conn, "live", "2026-11-22", text="A good day")
    days = {d["date"]: d for d in manage.list_days(conn, "all", TODAY, START, 3)}
    assert len(days) == 8                                                          # 20th..27th
    assert days["2026-11-22"]["counted"] is True and days["2026-11-22"]["entries"][0]["snippet"] == "A good day"


def test_cards_carry_summary_fields_and_tolerate_missing_summary(conn):
    summary(conn, "2026-11-27", steps=12345, spend_gbp=42.5, photo_count=3)
    days = {d["date"]: d for d in manage.list_days(conn, "gaps", TODAY, START, 3)}
    assert (days["2026-11-27"]["steps"], days["2026-11-27"]["spend_gbp"]) == (12345, 42.5)
    assert days["2026-11-26"] == {"date": "2026-11-26", "counted": False, "entries": [], "spend": [], "photos": [], "photos_total": 0,
                                    "locked": False}


def test_card_spend_is_per_currency_local_first(conn):
    # windows come from daily_summary: Melbourne 2026-11-27 = 2026-11-26T13:00Z .. 2026-11-27T13:00Z
    summary(conn, "2026-11-27", utc_start="2026-11-26T13:00:00Z", utc_end="2026-11-27T13:00:00Z")
    summary(conn, "2026-11-26", utc_start="2026-11-25T13:00:00Z", utc_end="2026-11-26T13:00:00Z")
    rows = [("2026-11-27T01:00:00Z", -20, "AUD", -10.0), ("2026-11-27T02:00:00Z", -30, "AUD", -15.0),
            ("2026-11-27T03:00:00Z", -5, "USD", -4.0), ("2026-11-27T04:00:00Z", -3, "GBP", -3.0)]
    for ts, amt, cur, gbp in rows:
        conn.execute("INSERT INTO transactions VALUES (?,?,?,?,?,?,?,0,0,'COMPLETED')", (ts, "M", "x", amt, cur, gbp, "c"))
    conn.execute("INSERT INTO transactions VALUES ('2026-11-27T05:00:00Z','M','x',-8,'EUR',NULL,'c',0,0,'COMPLETED')")  # no GBP yet
    conn.commit()
    days = {d["date"]: d for d in manage.list_days(conn, "gaps", TODAY, START, 3)}
    assert days["2026-11-27"]["spend"] == [
        {"currency": "AUD", "local": 50.0, "gbp": 25.0, "count": 2},     # most-used currency first
        {"currency": "GBP", "local": 3.0, "gbp": 3.0, "count": 1},
        {"currency": "USD", "local": 5.0, "gbp": 4.0, "count": 1}]
    assert days["2026-11-26"]["spend"] == []


def test_cards_carry_thumbnail_ids_for_visible_stored_photos_only(conn):
    summary(conn, "2026-11-27", utc_start="2026-11-26T13:00:00Z", utc_end="2026-11-27T13:00:00Z")
    rows = [(1, "2026-11-27T01:00:00Z", "a.jpg", 0, None), (2, "2026-11-27T02:00:00Z", "b.jpg", 0, None),
            (3, "2026-11-27T03:00:00Z", None, 0, None),               # metadata only: no image yet
            (4, "2026-11-27T04:00:00Z", "d.jpg", 1, None),            # hidden
            (5, "2026-11-27T05:00:00Z", None, 0, "2026-11-28T00:00:00Z"),   # deleted tombstone
            (6, "2026-11-27T06:00:00Z", "f.jpg", 0, None), (7, "2026-11-27T07:00:00Z", "g.jpg", 0, None),
            (8, "2026-11-27T08:00:00Z", "h.jpg", 0, None), (9, "2026-11-27T09:00:00Z", "i.jpg", 0, None)]
    for pid, ts, path, hidden, deleted in rows:
        conn.execute("INSERT INTO photo_metadata (id, taken_at) VALUES (?,?)", (pid, ts))
        conn.execute("INSERT INTO photo_files (photo_id, path, hidden, deleted_at) VALUES (?,?,?,?)", (pid, path, hidden, deleted))
    conn.execute("INSERT INTO photo_metadata (id, taken_at, is_screenshot) VALUES (10, '2026-11-27T10:00:00Z', 1)")
    conn.execute("INSERT INTO photo_files (photo_id, path) VALUES (10, 'shot.jpg')"); conn.commit()
    card = {d["date"]: d for d in manage.list_days(conn, "gaps", TODAY, START, 3)}["2026-11-27"]
    assert card["photos"] == [1, 2, 6, 7] and card["photos_total"] == 6        # first four; 6 visible in all


def test_day_detail_lists_every_photo_with_ids_and_states_but_not_deleted_ones(conn):
    summary(conn, "2026-11-27")
    for pid, ts, lat, path, hidden, deleted in [(1, "2026-11-27T01:00:00Z", -37.8, "a.jpg", 0, None),
                                               (2, "2026-11-27T02:00:00Z", None, "b.jpg", 1, None),      # no GPS, hidden
                                               (3, "2026-11-27T03:00:00Z", -37.8, None, 0, None),         # no image yet
                                               (4, "2026-11-27T04:00:00Z", -37.8, None, 0, "2026-11-28T00:00:00Z")]:
        conn.execute("INSERT INTO photo_metadata (id, taken_at, latitude, longitude) VALUES (?,?,?,?)", (pid, ts, lat, 144.9 if lat else None))
        if path or deleted:
            conn.execute("INSERT INTO photo_files (photo_id, path, hidden, deleted_at) VALUES (?,?,?,?)", (pid, path, hidden, deleted))
    conn.commit()
    ph = manage.day_detail(conn, "2026-11-27")["photos"]
    assert [(p["id"], p["has_file"], p["hidden"]) for p in ph] == [(1, 1, 0), (2, 1, 1), (3, 0, 0)]
    assert ph[1]["latitude"] is None


def test_trip_starting_today_has_no_days(conn):
    assert manage.list_days(conn, "gaps", TODAY, TODAY, 3) == []


# ---- day detail --------------------------------------------------------------

def test_day_detail_uses_the_local_day_window(conn):
    # Melbourne 2026-11-27 = 2026-11-26T13:00Z .. 2026-11-27T13:00Z
    summary(conn, "2026-11-27")
    for i in range(1000):
        conn.execute("INSERT INTO location_unified VALUES (?,?,?,?)",
                     (f"2026-11-27T{i // 60 % 12:02d}:{i % 60:02d}:00Z", -37.8 + i * 1e-5, 144.9, 1))
    conn.execute("INSERT INTO location_unified VALUES ('2026-11-27T20:00:00Z', 0, 0, 1)")        # next local day
    conn.execute("INSERT INTO known_places VALUES (1, 'Home', -37.8, 144.9, 1)")
    conn.execute("INSERT INTO places VALUES (1, 'Melbourne', 'St Kilda')")
    conn.execute("INSERT INTO place_visits VALUES (1, 1, '2026-11-27T01:00:00Z', '2026-11-27T03:00:00Z', 120, NULL, NULL)")
    conn.execute("INSERT INTO place_visits VALUES (2, 1, '2026-11-27T05:00:00Z', NULL, NULL, NULL, 1)")  # superseded
    conn.execute("INSERT INTO transactions VALUES ('2026-11-27T02:00:00Z','Cafe','x',-9,'AUD',-4.5,'food',0,0,'COMPLETED')")
    conn.execute("INSERT INTO transactions VALUES ('2026-11-27T02:00:00Z','Refund','x',18,'AUD',9,'food',0,0,'COMPLETED')")
    conn.execute("INSERT INTO photo_metadata VALUES (1, '2026-11-27T04:00:00Z', -37.8, 144.9, 0, 0)")
    conn.execute("INSERT INTO photo_metadata VALUES (2, '2026-11-27T04:00:00Z', -37.8, 144.9, 1, 0)")   # screenshot
    conn.execute("INSERT INTO flights VALUES ('Melbourne','Sydney','MEL','SYD','2026-11-27T05:00:00Z','2026-11-27T07:00:00Z')")
    conn.commit()
    entry(conn, "e", "2026-11-28", start="2026-11-26", end="2026-11-28", provenance="retro", text="Long weekend")

    d = manage.day_detail(conn, "2026-11-27")
    assert d["utc_start"] == "2026-11-26T13:00:00Z" and d["utc_end"] == "2026-11-27T13:00:00Z"
    assert 0 < len(d["track"]) <= manage.TRACK_MAX_POINTS + 1 and [0, 0] not in d["track"]
    assert [v["label"] for v in d["visits"]] == ["Home"] and d["visits"][0]["locality"] == "St Kilda"
    assert [t["merchant"] for t in d["transactions"]] == ["Cafe"]
    assert (d["transactions"][0]["amount"], d["transactions"][0]["currency"]) == (-9, "AUD")
    assert d["spend"] == [{"currency": "AUD", "local": 9.0, "gbp": 4.5, "count": 1}]
    assert len(d["photos"]) == 1 and d["flights"][0]["destination_iata"] == "SYD"
    assert d["entries"][0]["text"] == "Long weekend"
    assert d["summary"]["timezone"] == "Australia/Melbourne"


# ---- entries -----------------------------------------------------------------

def test_list_entries_search_filter_and_literal_wildcards(conn):
    entry(conn, "a", "2026-11-21", text="100% sunny at the beach")
    entry(conn, "b", "2026-11-22", text="plain day", provenance="retro", source="retro")
    assert manage.list_entries(conn, q="100%")["total"] == 1                       # % is literal
    assert manage.list_entries(conn, q="%")["total"] == 1
    assert manage.list_entries(conn, provenance="retro")["entries"][0]["id"] == "b"
    assert manage.list_entries(conn, date_from="2026-11-22")["total"] == 1
    assert [e["id"] for e in manage.list_entries(conn)["entries"]] == ["b", "a"]    # newest first
    assert manage.list_entries(conn, limit=1, offset=1)["entries"][0]["id"] == "a"


def test_update_validates_and_delete_removes(conn):
    entry(conn, "a", "2026-11-21", text="old")
    assert manage.update_entry(conn, "a", {"text": "  new text ", "rating": 7, "tags": " x, y "}) is True
    row = manage.get_entry(conn, "a")
    assert (row["text"], row["rating"], row["tags"]) == ("new text", 7, "x, y")
    assert manage.update_entry(conn, "a", {"rating": 0}) is True and manage.get_entry(conn, "a")["rating"] is None
    for bad in ({"text": "  "}, {"rating": 11}, {"energy": 6}, {}):
        with pytest.raises(ValueError):
            manage.update_entry(conn, "a", bad)
    assert manage.update_entry(conn, "missing", {"text": "x"}) is False
    assert manage.delete_entry(conn, "a") is True and manage.delete_entry(conn, "a") is False


def test_export_formats(conn):
    entry(conn, "a", "2026-11-21", text="hello")
    content, media, name = manage.export_entries(conn, "json")
    assert json.loads(content)[0]["text"] == "hello" and media == "application/json" and name.endswith(".json")
    md, media, name = manage.export_entries(conn, "md")
    assert "## 2026-11-21" in md and "hello" in md and name.endswith(".md")


# ---- routes ------------------------------------------------------------------

@pytest.fixture
def client(get_conn):
    app = FastAPI()
    app.include_router(manage_routes.router, prefix="/upload/journal")
    app.dependency_overrides[require_upload_token] = lambda: None
    with patch.object(manage_routes, "get_conn", get_conn), patch.object(manage_routes, "push_entry_ids") as push, \
         patch.object(manage_routes, "_after_delete") as after, patch.object(manage_routes, "reconcile_all") as rec, \
         patch.object(manage_routes, "first_period_start", return_value=datetime(2026, 6, 11)):
        c = TestClient(app); c.get_conn, c.push, c.after, c.rec = get_conn, push, after, rec
        yield c


def test_routes_validate_input(client):
    assert client.get("/upload/journal/days?mode=nope").status_code == 422
    assert client.get("/upload/journal/days/not-a-date").status_code == 400
    assert client.get("/upload/journal/entries?date_from=soon").status_code == 400
    assert client.get("/upload/journal/export?format=pdf").status_code == 422


def test_days_route_returns_cards(client):
    r = client.get("/upload/journal/days?mode=gaps")
    assert r.status_code == 200 and r.json()["count"] == len(r.json()["days"]) > 100


def test_patch_and_delete_routes_trigger_sync(client):
    c = client.get_conn()
    entry(c, "a", "2026-11-21", text="old"); c.close()
    assert client.patch("/upload/journal/entries/a", json={"text": "edited"}).status_code == 200
    client.push.assert_called_once_with(["a"])
    assert client.patch("/upload/journal/entries/a", json={"rating": 99}).status_code == 400
    assert client.patch("/upload/journal/entries/nope", json={"text": "x"}).status_code == 404
    assert client.delete("/upload/journal/entries/nope").status_code == 404
    assert client.delete("/upload/journal/entries/a").status_code == 200
    ((days,), _), = client.after.call_args_list
    assert days == ["2026-11-21"]


def test_sync_and_export_routes(client):
    r = client.post("/upload/journal/sync")
    assert r.json() == {"status": "accepted", "entries": 0}
    client.rec.assert_called_once()
    r = client.get("/upload/journal/export?format=md")
    assert r.status_code == 200 and "attachment" in r.headers["content-disposition"]


# ---- day locks and changing the days an entry covers ------------------------------------------------------------

from database.journal import locks  # noqa: E402


def lock(conn, *days):
    for d in days:
        locks.set_lock(conn, d, True)
    conn.commit()


def test_locks_are_dates_only_and_unlocked_by_default(conn):
    assert locks.locked_days(conn) == set()
    lock(conn, "2026-11-21", "2026-11-22")
    locks.set_lock(conn, "2026-11-22", False); conn.commit()
    assert locks.locked_days(conn) == {"2026-11-21"}
    cols = [r[1] for r in conn.execute("PRAGMA table_info(journal_day_locks)")]
    assert cols == ["local_date", "locked_at"]                         # nothing private is stored


def test_a_database_without_the_lock_table_has_nothing_locked(conn):
    conn.execute("DROP TABLE journal_day_locks"); conn.commit()
    assert locks.locked_days(conn) == set()
    locks.check_range(conn, "2026-11-21", "2026-11-25")                 # does not raise


def test_an_entry_is_locked_when_any_day_it_covers_is_locked(conn):
    entry(conn, "a", "2026-11-25", start="2026-11-21", end="2026-11-24", provenance="retro")
    entry(conn, "b", "2026-11-26")
    lock(conn, "2026-11-23")
    got = {e["id"]: e["locked"] for e in manage.list_entries(conn)["entries"]}
    assert got == {"a": True, "b": False}
    summary(conn, "2026-11-23")
    d = manage.day_detail(conn, "2026-11-23")
    assert d["locked"] is True and [e["locked"] for e in d["entries"]] == [True]


def test_day_cards_say_whether_they_are_locked(conn):
    lock(conn, "2026-11-25")
    cards = {c["date"]: c for c in manage.list_days(conn, "all", TODAY, START, 3)}
    assert cards["2026-11-25"]["locked"] is True and cards["2026-11-24"]["locked"] is False


def test_change_dates_moves_a_single_day_entry_and_keeps_when_it_was_written(conn):
    entry(conn, "a", "2026-11-26")                                       # written live on the 26th
    row = manage.get_entry(conn, "a")
    r = manage.change_dates(conn, row, {"covers_start": "2026-11-24"})
    assert (r["covers_start"], r["covers_end"], r["provenance"], r["source"], r["lag_days"]) == (
        "2026-11-24", "2026-11-24", "retro", "retro", 2)
    assert r["old_days"] == ["2026-11-26"] and r["new_days"] == ["2026-11-24"]
    saved = manage.get_entry(conn, "a")
    assert saved["ts_utc"] == "2026-11-26T10:00:00Z" and saved["local_date"] == "2026-11-26"


def test_change_dates_back_to_the_day_written_makes_it_live_again(conn):
    entry(conn, "a", "2026-11-26", start="2026-11-24", end="2026-11-24", provenance="retro", source="retro")
    r = manage.change_dates(conn, manage.get_entry(conn, "a"), {"covers_start": "2026-11-26", "covers_end": "2026-11-26"})
    assert (r["provenance"], r["source"], r["lag_days"]) == ("contemporaneous", "quick", None)


def test_other_sources_are_kept_when_the_provenance_flips(conn):
    entry(conn, "a", "2026-11-26", source="full")
    r = manage.change_dates(conn, manage.get_entry(conn, "a"), {"covers_start": "2026-11-25"})
    assert (r["provenance"], r["source"]) == ("retro", "full")


def test_changing_only_the_start_keeps_the_length_and_only_the_end_changes_where_it_stops(conn):
    entry(conn, "a", "2026-11-27", start="2026-11-22", end="2026-11-24", provenance="retro")
    r = manage.change_dates(conn, manage.get_entry(conn, "a"), {"covers_start": "2026-11-23"})
    assert (r["covers_start"], r["covers_end"]) == ("2026-11-23", "2026-11-25") and r["lag_days"] == 2
    r = manage.change_dates(conn, manage.get_entry(conn, "a"), {"covers_end": "2026-11-26"})
    assert (r["covers_start"], r["covers_end"]) == ("2026-11-23", "2026-11-26") and r["lag_days"] == 1


@pytest.mark.parametrize("fields, why", [
    ({"covers_start": "soon"}, "date"),
    ({"covers_start": "2026-11-26", "covers_end": "2026-11-24"}, "before the first"),
    ({"covers_start": "2026-11-27"}, "after the day it was written"),
    ({"covers_start": "2026-11-01", "covers_end": "2026-11-26"}, "at most 14 days"),
])
def test_change_dates_refuses_bad_ranges(conn, fields, why):
    entry(conn, "a", "2026-11-26")
    with pytest.raises(ValueError, match=why):
        manage.change_dates(conn, manage.get_entry(conn, "a"), fields)
    assert manage.get_entry(conn, "a")["covers_start"] == "2026-11-26"


def test_change_dates_refuses_a_locked_target_and_the_limit_matches_new_entries(conn):
    entry(conn, "a", "2026-11-26")
    lock(conn, "2026-11-24")
    with pytest.raises(locks.DayLocked) as e:
        manage.change_dates(conn, manage.get_entry(conn, "a"), {"covers_start": "2026-11-24"})
    assert e.value.days == ["2026-11-24"]
    from upload.journal import router as quick
    assert manage.MAX_COVERS_DAYS == quick.MAX_COVERS_DAYS


def test_lock_routes_lock_only_past_days(client):
    today = "2099-01-01"
    assert client.put("/upload/journal/days/not-a-date/lock").status_code == 400
    assert client.put(f"/upload/journal/days/{today}/lock").status_code == 400
    assert client.put("/upload/journal/days/2026-11-21/lock").json() == {"day": "2026-11-21", "locked": True}
    c = client.get_conn()
    assert locks.locked_days(c) == {"2026-11-21"}; c.close()
    assert client.delete("/upload/journal/days/2026-11-21/lock").json() == {"day": "2026-11-21", "locked": False}
    c = client.get_conn()
    assert locks.locked_days(c) == set(); c.close()


def test_a_locked_day_refuses_edit_redate_and_delete_with_423(client):
    c = client.get_conn()
    entry(c, "a", "2026-11-22"); entry(c, "b", "2026-11-23"); lock(c, "2026-11-22"); c.close()
    for r in (client.patch("/upload/journal/entries/a", json={"text": "x"}),
              client.patch("/upload/journal/entries/a", json={"covers_start": "2026-11-21"}),
              client.delete("/upload/journal/entries/a")):
        assert r.status_code == 423 and "2026-11-22 is locked" in r.json()["detail"]
    client.push.assert_not_called(); client.after.assert_not_called()
    assert client.patch("/upload/journal/entries/b", json={"text": "fine"}).status_code == 200      # another day is free
    assert client.patch("/upload/journal/entries/b", json={"covers_start": "2026-11-22"}).status_code == 423   # into a lock
    assert client.delete("/upload/journal/days/2026-11-22/lock").status_code == 200
    assert client.patch("/upload/journal/entries/a", json={"text": "now allowed"}).status_code == 200


def test_patch_with_dates_returns_the_new_state_and_refreshes_old_and_new_days(client):
    c = client.get_conn()
    entry(c, "a", "2026-11-26"); c.close()
    with patch.object(manage_routes, "_after_dates") as after:
        r = client.patch("/upload/journal/entries/a", json={"covers_start": "2026-11-24", "covers_end": "2026-11-24", "text": "moved"})
    assert r.status_code == 200
    assert r.json() == {"status": "success", "id": "a", "covers_start": "2026-11-24", "covers_end": "2026-11-24",
                        "provenance": "retro", "lag_days": 2, "source": "retro"}
    after.assert_called_once_with(["a"], ["2026-11-24", "2026-11-26"])
    client.push.assert_not_called()                                                                  # _after_dates pushes
    c = client.get_conn()
    row = manage.get_entry(c, "a"); c.close()
    assert (row["text"], row["covers_start"], row["provenance"]) == ("moved", "2026-11-24", "retro")


def test_a_bad_date_change_leaves_the_entry_and_the_text_untouched(client):
    c = client.get_conn()
    entry(c, "a", "2026-11-26", text="keep me"); c.close()
    r = client.patch("/upload/journal/entries/a", json={"text": "lost?", "covers_start": "2026-12-30"})
    assert r.status_code == 400
    c = client.get_conn()
    assert manage.get_entry(c, "a")["text"] == "keep me"; c.close()
    assert client.patch("/upload/journal/entries/a", json={"covers_start": None}).status_code == 400
    assert client.patch("/upload/journal/entries/a", json={}).status_code == 400


# ---- photo descriptions on the day's photos (the Dashboard lightbox) --------------------------------------------

DESC_TABLES = """
CREATE TABLE photo_descriptions (id INTEGER PRIMARY KEY, photo_id INTEGER, model TEXT, prompt_version TEXT, status TEXT,
    summary TEXT, keywords_json TEXT, is_current INTEGER DEFAULT 1);
CREATE TABLE photo_redescribe_queue (photo_id INTEGER PRIMARY KEY, requested_at TEXT);
"""


def test_day_photos_carry_the_current_description_and_whether_a_new_one_is_queued(conn):
    summary(conn, "2026-11-27")
    conn.executescript(DESC_TABLES)
    for pid in (1, 2, 3, 4):
        conn.execute("INSERT INTO photo_metadata (id, taken_at) VALUES (?, ?)", (pid, f"2026-11-27T0{pid}:00:00Z"))
        conn.execute("INSERT INTO photo_files (photo_id, path) VALUES (?, ?)", (pid, f"{pid}.jpg"))
    conn.execute("INSERT INTO photo_descriptions VALUES (1, 1, 'm', 'v8c', 'ok', 'A pier at dusk.', '[\"pier\", \"dusk\"]', 1)")
    conn.execute("INSERT INTO photo_descriptions VALUES (2, 2, 'm', 'v8c', 'flagged', 'Someone I should not show.', '[]', 1)")
    conn.execute("INSERT INTO photo_descriptions VALUES (3, 3, 'm', 'v8b', 'ok', 'Superseded text.', '[]', 0)")   # not current
    conn.execute("INSERT INTO photo_redescribe_queue VALUES (1, '2026-11-28T00:00:00Z')")
    conn.commit()
    ph = {p["id"]: p for p in manage.day_detail(conn, "2026-11-27")["photos"]}
    assert ph[1]["description"] == "A pier at dusk." and ph[1]["description_keywords"] == ["pier", "dusk"]
    assert ph[1]["description_version"] == "v8c" and ph[1]["redescribe_queued"] is True
    assert ph[2]["description"] is None and ph[2]["description_status"] == "flagged"       # a flagged one is not shown
    assert ph[3]["description"] is None and ph[3]["redescribe_queued"] is False            # only the current row counts
    assert ph[4]["description"] is None and ph[4]["description_status"] is None and ph[4]["description_keywords"] == []


def test_day_photos_still_listed_when_description_tables_are_missing(conn):
    summary(conn, "2026-11-27")
    conn.execute("INSERT INTO photo_metadata (id, taken_at) VALUES (1, '2026-11-27T01:00:00Z')")
    conn.execute("INSERT INTO photo_files (photo_id, path) VALUES (1, 'a.jpg')"); conn.commit()
    p = manage.day_detail(conn, "2026-11-27")["photos"][0]
    assert p["id"] == 1 and p["description"] is None and p["redescribe_queued"] is False and p["comment"] is None


def test_day_track_draws_the_cleaned_position_and_falls_back_to_the_recorded_one(conn):
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS location_overland (id INTEGER PRIMARY KEY, timestamp TEXT);
        CREATE TABLE location_track_clean (overland_id INTEGER PRIMARY KEY, latitude REAL, longitude REAL, moving INTEGER,
                                           spike INTEGER, misplaced REAL);""")
    lo, hi = "2026-11-27T00:00:00Z", "2026-11-28T00:00:00Z"
    for i in range(5):
        ts = f"2026-11-27T01:0{i}:00Z"
        conn.execute("INSERT INTO location_unified VALUES (?,?,?,?)", (ts, 10 + i, 20 + i, None))
        conn.execute("INSERT INTO location_overland (id, timestamp) VALUES (?, ?)", (i + 1, ts))
    # 1 and 2: one still stretch. 3: a spike. 4 and 5: not cleaned yet.
    conn.executemany("INSERT INTO location_track_clean VALUES (?, 1, 2, 0, ?, NULL)", [(1, 0), (2, 0), (3, 1)])
    assert manage._track(conn, lo, hi) == [[2, 1], [23, 13], [24, 14]]
