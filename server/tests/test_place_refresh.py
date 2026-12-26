"""Location cards following place edits (database/review/place_changes.py, place_refresh.py). Invented places only."""

import json
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pytest

import database.connection as connection
from config import general
from database.location.known_places.table import table as places_table
from database.location.sub_places.table import SubPlaceRecord, table as subs_table
from database.location.visit_sub_place_status.table import table as status_table
from database.location.visit_sub_places.table import table as rows_table
from database.places.table import table as geo_table
from database.review import place_refresh, service, sub_place_scan as scan
from database.review.actions import table as actions_table
from database.review.place_changes import table as changes_table
from database.review.queue import table as queue
from database.review.registry import Conflict

T0 = datetime(2026, 1, 1, 10, tzinfo=timezone.utc)
M = 1 / 111_320          # one metre of latitude in degrees
HOME, AWAY = 1, 2        # 50 km apart, so neither is the other's neighbour
FAR = 50_000 * M


def later():
    """A moment by which edits made just now have gone quiet."""
    return datetime.now(timezone.utc) + timedelta(seconds=place_refresh.QUIET_SECS + 5)


def at(mins, day=0):
    return (T0 + timedelta(days=day, minutes=mins)).strftime("%Y-%m-%dT%H:%M:%SZ")


@pytest.fixture
def db(tmp_path):
    with patch.object(connection, "DB_FILE", tmp_path / "t.db"), \
         patch.object(general, "SUB_PLACE_SUGGESTIONS", "on"), \
         patch.object(general, "LOC_PLACE_CLUSTERS_MODE", "off"), \
         patch.object(general, "LOC_PLACE_TYPES_MODE", "off"):
        for t in (geo_table, places_table, subs_table, rows_table, status_table, queue, actions_table, changes_table):
            t.init()
        with connection.get_conn() as conn:
            conn.executescript("""
                CREATE TABLE location_unified_clean (timestamp TEXT, latitude REAL, longitude REAL, accuracy REAL);
            """)
            places_table.init_cleaned_view()
        yield tmp_path


def run(sql, *args):
    with connection.get_conn() as conn:
        return conn.execute(sql, args).fetchall()


def add_place(pid, metres, radius=200):
    run("INSERT INTO known_places (id, label, latitude, longitude, radius_m, first_seen) VALUES (?, ?, ?, 0.0, ?, ?)",
        pid, f"Invented {pid}", metres * M, radius, at(0))


def add_stops(pid, base, days=4):
    """A visit a day, each with half an hour 100 m from the pin: a spot worth a card."""
    with connection.get_conn() as conn:
        for day in range(days):
            conn.executemany("INSERT INTO location_unified_clean VALUES (?, ?, 0.0, 5)",
                             [(at(m, day + pid * 10), (base + 100) * M) for m in range(0, 41)])
            conn.execute("INSERT INTO place_visits (known_place_id, arrived_at, departed_at, duration_mins) "
                         "VALUES (?, ?, ?, 40)", (pid, at(0, day + pid * 10), at(40, day + pid * 10)))


def cards(kind="new_spot"):
    return {json.loads(r["payload"])["known_place_id"]: dict(r)
            for r in run("SELECT * FROM review_queue WHERE kind = ?", kind)}


def changes():
    return [r["place_id"] for r in run("SELECT place_id FROM place_changes ORDER BY id")]


def two_places():
    add_place(HOME, 0)
    add_place(AWAY, 50_000)
    add_stops(HOME, 0)
    add_stops(AWAY, 50_000)


def refresh():
    with connection.get_conn() as conn:
        last = place_refresh.due(conn, later())
        return place_refresh.refresh(conn, last)


def test_every_kind_of_edit_is_noted_but_visit_counts_are_not(db):
    add_place(HOME, 0)
    run("DELETE FROM place_changes")
    run("UPDATE known_places SET visit_count = 9, last_visited = ?, notes = 'x' WHERE id = 1", at(5))
    run("UPDATE known_places SET label = label, radius_m = radius_m WHERE id = 1")
    assert changes() == []

    run("UPDATE known_places SET radius_m = 100 WHERE id = 1")
    assert [r["radius_m"] for r in run("SELECT radius_m FROM place_changes")] == [200, 100]   # as it was, as it is
    for sql in ("UPDATE known_places SET label = 'New' WHERE id = 1",
                "UPDATE known_places SET latitude = latitude + 0.001 WHERE id = 1",
                "UPDATE known_places SET deleted_at = '2026-01-02' WHERE id = 1"):
        run("DELETE FROM place_changes")
        run(sql)
        assert changes() == [1, 1], sql

    run("DELETE FROM place_changes")
    sub = subs_table.insert(SubPlaceRecord(known_place_id=1, name="Desk", latitude=0.0, longitude=0.0, radius_m=20))
    subs_table.update(sub, radius_m=30)
    subs_table.archive_sub_place(sub)
    assert changes() and set(changes()) == {1}


def test_waits_for_edits_to_stop_but_not_for_ever(db):
    add_place(HOME, 0)
    now = datetime.now(timezone.utc)
    with connection.get_conn() as conn:
        assert place_refresh.updating(conn)
        assert place_refresh.due(conn, now) is None
        assert place_refresh.due(conn, later()) == 1
        old = place_refresh._stamp(now - timedelta(seconds=place_refresh.MAX_WAIT_SECS + 5))
        conn.execute("INSERT INTO place_changes (place_id, changed_at) VALUES (1, ?)", (old,))
        assert place_refresh.due(conn, now) == 2
        assert not place_refresh.updating(conn, now + timedelta(seconds=place_refresh.STALE_SECS + 5))


def test_only_the_edited_place_and_its_neighbours_are_looked_at(db):
    two_places()
    refresh()
    assert set(cards()) == {HOME, AWAY} and changes() == []
    before = cards()

    # A card the pass must not judge: away from the edit, it stays open even though it no longer applies.
    run("DELETE FROM location_unified_clean WHERE latitude > ?", FAR - 1000 * M)
    run("UPDATE known_places SET label = 'Renamed' WHERE id = 1")
    result = refresh()
    assert result["places"] == 1
    assert cards()[HOME]["payload"] != before[HOME]["payload"] and "Renamed" in cards()[HOME]["title"]
    assert cards()[AWAY] == before[AWAY]


def test_a_neighbour_of_the_old_position_is_included(db):
    add_place(HOME, 0)
    add_place(AWAY, 300)
    run("DELETE FROM place_changes")
    run("UPDATE known_places SET latitude = ? WHERE id = 1", FAR)
    with connection.get_conn() as conn:
        rows = conn.execute("SELECT place_id, latitude, longitude, radius_m FROM place_changes").fetchall()
        assert place_refresh.affected(conn, rows) == {HOME, AWAY}


def test_a_deleted_place_loses_its_cards_and_a_restored_one_gets_them_back(db):
    two_places()
    refresh()
    places_table.soft_delete_place(HOME, at(1))
    refresh()
    assert (cards()[HOME]["status"], cards()[HOME]["resolved_by"]) == ("resolved", "auto")
    assert cards()[AWAY]["status"] == "open"
    places_table.restore_place(HOME)
    refresh()
    assert cards()[HOME]["status"] == "open" and cards()[HOME]["resolved_by"] is None


def test_a_card_the_owner_answered_is_left_alone(db):
    two_places()
    refresh()
    card = cards()[HOME]
    with connection.get_conn() as conn:
        service.perform(conn, card["id"], "dismiss", {"reason": "not_a_place"})
    run("UPDATE known_places SET label = 'Renamed' WHERE id = 1")
    refresh()
    assert cards()[HOME]["status"] == "dismissed" and "Renamed" not in cards()[HOME]["title"]


def test_a_press_on_a_card_that_has_changed_does_nothing(db):
    two_places()
    refresh()
    card = cards()[HOME]
    seen = json.loads(card["explanation"])["hash"]
    run("UPDATE known_places SET label = 'Renamed' WHERE id = 1")
    refresh()
    assert json.loads(cards()[HOME]["explanation"])["hash"] != seen
    with connection.get_conn() as conn:
        with pytest.raises(Conflict):
            service.perform(conn, card["id"], "ask_later", expected=seen)
    assert cards()[HOME]["deferred_at"] is None
    with connection.get_conn() as conn:
        service.perform(conn, card["id"], "ask_later", expected=json.loads(cards()[HOME]["explanation"])["hash"])
    assert cards()[HOME]["deferred_at"]

    places_table.soft_delete_place(HOME, at(1))
    refresh()
    with connection.get_conn() as conn:
        with pytest.raises(Conflict):
            service.perform(conn, card["id"], "ask_later", expected=seen)


def test_a_failed_pass_keeps_the_changes(db):
    add_place(HOME, 0)
    with patch.object(scan, "scan", side_effect=RuntimeError("boom")):
        with pytest.raises(RuntimeError):
            refresh()
    assert changes() == [1]
