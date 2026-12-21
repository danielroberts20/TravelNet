"""The owner's "hide from Trevor" switch on journal entries (privacy audit follow-up, 2026-12-18)."""
import sqlite3
from datetime import datetime
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from auth import require_upload_token
from database.journal import brief as brief_mod
from database.journal import sync as sync_mod
from database.journal.sync import push_entry_ids, reconcile_all
from database.journal.table import JournalTable
from upload.journal import manage as manage_routes

SCHEMA = """
CREATE TABLE places (id INTEGER PRIMARY KEY);
CREATE TABLE state_of_mind (id TEXT PRIMARY KEY, kind TEXT, start_ts TEXT, end_ts TEXT, valence REAL, classification TEXT);
CREATE TABLE mood_labels (som_id TEXT, label TEXT);
CREATE TABLE mood_associations (som_id TEXT, association TEXT);
"""


def _make(path):
    def _get_conn(*a, **k):
        c = sqlite3.connect(path); c.row_factory = sqlite3.Row
        return c
    return _get_conn


@pytest.fixture
def get_conn(tmp_path):
    path = tmp_path / "t.db"
    c = sqlite3.connect(path); c.executescript(SCHEMA); c.commit(); c.close()
    gc = _make(path)
    with patch("database.journal.table.get_conn", gc):
        JournalTable().init()
    return gc


def _entry(conn, id, text="hello", visible=1, covers="2026-09-04"):
    conn.execute("""INSERT INTO journal_entries (id, ts_utc, local_date, source, provenance, text, covers_start, covers_end,
                    import_key, trevor_visible) VALUES (?,?,?,?,?,?,?,?,?,?)""",
                 (id, "2026-09-05T03:04:02Z", "2026-09-04", "quick", "contemporaneous", text, covers, covers,
                  "KEY-" + id, visible))
    conn.commit()


def test_new_entries_are_visible_to_trevor_by_default(get_conn):
    c = get_conn()
    c.execute("""INSERT INTO journal_entries (id, ts_utc, local_date, source, text) VALUES ('d','2026-09-05T00:00:00Z','2026-09-05','quick','x')""")
    assert c.execute("SELECT trevor_visible FROM journal_entries WHERE id='d'").fetchone()[0] == 1


def test_the_view_hides_switched_off_entries_and_internal_columns(get_conn):
    c = get_conn(); _entry(c, "shown", "SHOWN-TEXT"); _entry(c, "hidden", "HIDDEN-TEXT", visible=0)
    rows = c.execute("SELECT * FROM journal_visible").fetchall()
    assert [r["id"] for r in rows] == ["shown"]
    assert "HIDDEN-TEXT" not in str([tuple(r) for r in rows])
    assert "import_key" not in rows[0].keys() and "trevor_visible" not in rows[0].keys()


def test_an_older_table_without_the_column_is_upgraded_and_keeps_its_entries(tmp_path):
    path = tmp_path / "old.db"
    c = sqlite3.connect(path)
    c.executescript(SCHEMA + """CREATE TABLE journal_entries (id TEXT PRIMARY KEY, ts_utc TEXT NOT NULL, local_date TEXT NOT NULL,
        tz TEXT, utc_offset TEXT, covers_start TEXT, covers_end TEXT, lag_days INTEGER, source TEXT NOT NULL,
        provenance TEXT NOT NULL DEFAULT 'contemporaneous', text TEXT NOT NULL, rating INTEGER, energy INTEGER, tags TEXT,
        mood_self INTEGER, valence_self REAL, latitude REAL, longitude REAL, place_id INTEGER, enrichment_json TEXT,
        import_key TEXT UNIQUE, created_at TEXT NOT NULL DEFAULT '2026-01-01T00:00:00Z');
        INSERT INTO journal_entries (id, ts_utc, local_date, source, text) VALUES ('o','2026-09-05T00:00:00Z','2026-09-05','quick','old');""")
    c.commit(); c.close()
    with patch("database.journal.table.get_conn", _make(path)):
        JournalTable().init(); JournalTable().init()            # idempotent
    c = _make(path)()
    assert c.execute("SELECT trevor_visible FROM journal_entries WHERE id='o'").fetchone()[0] == 1
    assert [r[0] for r in c.execute("SELECT id FROM journal_visible")] == ["o"]


def test_push_sends_visible_entries_and_asks_trevor_to_drop_hidden_ones(get_conn):
    c = get_conn(); _entry(c, "shown"); _entry(c, "hidden", visible=0)
    with patch.object(sync_mod, "get_conn", get_conn), \
         patch.object(sync_mod, "push_to_trevor", return_value=True) as push:
        push_entry_ids(["shown", "hidden"])
    sent, = push.call_args.args
    assert [e["id"] for e in sent] == ["shown"] and push.call_args.kwargs["delete_ids"] == ["hidden"]


def test_reconcile_never_sends_hidden_entries(get_conn):
    c = get_conn(); _entry(c, "shown"); _entry(c, "hidden", "HIDDEN-TEXT", visible=0)
    with patch.object(sync_mod, "get_conn", get_conn), \
         patch.object(sync_mod, "push_to_trevor", return_value=True) as push:
        assert reconcile_all() == 1
    sent, = push.call_args.args
    assert [e["id"] for e in sent] == ["shown"] and "HIDDEN-TEXT" not in str(sent)


def test_push_payload_carries_delete_ids_only_when_there_are_some():
    with patch.object(sync_mod.httpx, "post") as post:
        post.return_value.status_code = 200
        sync_mod.push_to_trevor([{"id": "x"}])
        assert "delete_ids" not in post.call_args.kwargs["json"]
        sync_mod.push_to_trevor([], delete_ids=["y"])
        assert post.call_args.kwargs["json"]["delete_ids"] == ["y"]


def test_day_briefs_do_not_quote_hidden_entries(get_conn):
    c = get_conn()
    _entry(c, "shown", "We loved the harbour", covers="2026-08-01")
    _entry(c, "hidden", "SECRET harbour thoughts", visible=0, covers="2026-08-02")
    out = brief_mod.past_mentions(c, {1: "Harbour Bridge"}, "2026-09-01")
    assert "SECRET" not in str(out) and "loved the harbour" in str(out)


@pytest.fixture
def client(get_conn):
    app = FastAPI()
    app.include_router(manage_routes.router, prefix="/upload/journal")
    app.dependency_overrides[require_upload_token] = lambda: None
    with patch.object(manage_routes, "get_conn", get_conn), patch.object(manage_routes, "push_entry_ids") as push, \
         patch.object(manage_routes, "first_period_start", return_value=datetime(2026, 6, 11)):
        c = TestClient(app); c.get_conn, c.push = get_conn, push
        yield c


def test_route_switches_the_flag_and_tells_trevor(client):
    c = client.get_conn(); _entry(c, "e1")
    r = client.put("/upload/journal/entries/e1/trevor", json={"visible": False})
    assert r.status_code == 200 and r.json()["trevor_visible"] is False
    assert c.execute("SELECT trevor_visible FROM journal_entries WHERE id='e1'").fetchone()[0] == 0
    client.push.assert_called_with(["e1"])
    assert client.put("/upload/journal/entries/e1/trevor", json={"visible": True}).status_code == 200
    assert c.execute("SELECT trevor_visible FROM journal_entries WHERE id='e1'").fetchone()[0] == 1


def test_route_404_for_unknown_entry_and_422_for_bad_body(client):
    assert client.put("/upload/journal/entries/nope/trevor", json={"visible": True}).status_code == 404
    assert client.put("/upload/journal/entries/nope/trevor", json={"visible": "maybe"}).status_code == 422


def test_entries_list_reports_the_flag(client):
    c = client.get_conn(); _entry(c, "e1", visible=0)
    with patch.object(manage_routes, "first_period_start", return_value=datetime(2026, 6, 11)):
        out = client.get("/upload/journal/entries").json()
    assert out["entries"][0]["trevor_visible"] == 0
