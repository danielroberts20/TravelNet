"""Sub-place and place suggestions in the Location review queue. Invented places and coordinates only."""

import json
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pytest

import database.connection as connection
from config import general
from database.location.sub_places.table import SubPlaceRecord, table as subs_table
from database.location.visit_sub_place_status.table import table as status_table
from database.location.visit_sub_places.table import table as rows_table
from database.review import service, sub_place_scan as scan
from database.review.actions import table as actions_table
from database.review.queue import table as queue
from database.review.registry import Conflict

T0 = datetime(2026, 1, 1, 10, tzinfo=timezone.utc)
M = 1 / 111_320          # one metre of latitude in degrees


def at(mins, day=0):
    return (T0 + timedelta(days=day, minutes=mins)).strftime("%Y-%m-%dT%H:%M:%SZ")


def points(start, end, metres=0.0, day=0, base=0.0):
    return [{"timestamp": at(m, day), "latitude": base + metres * M, "longitude": 0.0, "accuracy": 5}
            for m in range(start, end + 1)]


@pytest.fixture
def db(tmp_path):
    with patch.object(connection, "DB_FILE", tmp_path / "t.db"), \
         patch.object(general, "SUB_PLACE_RESCAN_MODE", "live"), \
         patch.object(general, "SUB_PLACE_SUGGESTIONS", "on"):
        with connection.get_conn() as conn:
            conn.executescript("""
                CREATE TABLE known_places (id INTEGER PRIMARY KEY, label TEXT, latitude REAL, longitude REAL,
                                           radius_m INTEGER, deleted_at TEXT, merged_into INTEGER);
                CREATE TABLE place_visits (id INTEGER PRIMARY KEY, known_place_id INTEGER, arrived_at TEXT, departed_at TEXT);
                CREATE VIEW place_visits_cleaned AS SELECT * FROM place_visits;
                CREATE TABLE location_unified_clean (timestamp TEXT, latitude REAL, longitude REAL, accuracy REAL);
                INSERT INTO known_places VALUES (1, 'Park', 0, 0, 500, NULL, NULL);
            """)
        for t in (subs_table, rows_table, status_table, queue, actions_table):
            t.init()
        yield


def visit(visit_id, pts, place=1):
    with connection.get_conn() as conn:
        conn.execute("INSERT INTO place_visits VALUES (?, ?, ?, ?)",
                     (visit_id, place, pts[0]["timestamp"], pts[-1]["timestamp"]))
        conn.executemany("INSERT INTO location_unified_clean VALUES (:timestamp, :latitude, :longitude, :accuracy)", pts)


def items(kind, status="open"):
    with connection.get_conn() as conn:
        return [dict(r) for r in conn.execute("SELECT * FROM review_queue WHERE kind = ? AND status = ?", (kind, status))]


def scalar(sql, *args):
    with connection.get_conn() as conn:
        return conn.execute(sql, args).fetchone()[0]


def act(item_id, action, params=None):
    with connection.get_conn() as conn:
        return service.perform(conn, item_id, action, params or {})


def undo(action_id):
    with connection.get_conn() as conn:
        return service.undo(conn, action_id)


ACTIVE_ROWS = "SELECT COUNT(*) FROM visit_sub_places WHERE removed_at IS NULL"


def test_a_stop_needs_time_and_a_spot_needs_two_visits():
    assert scan.still_stretches(points(0, 9)) == []
    stop = scan.still_stretches(points(0, 20))[0]
    assert stop["minutes"] == 20
    assert scan.cluster_spots([{**stop, "visit_id": 1}], 2, 30) == []
    spot = scan.cluster_spots([{**stop, "visit_id": 1}, {**stop, "visit_id": 2}], 2, 30)[0]
    assert (spot["visits"], spot["minutes"], spot["radius_m"]) == (2, 40, 20)


def test_naming_a_spot_fills_in_visits_and_undo_takes_them_out(db):
    visit(1, points(0, 20))
    visit(2, points(0, 20, day=1))
    scan.scan()
    scan.scan()                                     # a second run refreshes, never duplicates
    (item,) = items("new_spot")
    with pytest.raises(ValueError):
        act(item["id"], "name_spot", {"name": " "})
    done = act(item["id"], "name_spot", {"name": "Bench", "radius_m": "25"})
    assert scalar("SELECT radius_m FROM sub_places WHERE name = 'Bench'") == 25
    assert scalar(ACTIVE_ROWS) == 2
    undo(done["action_id"])
    assert scalar(ACTIVE_ROWS) == 0
    assert scalar("SELECT COUNT(*) FROM sub_places WHERE archived_at IS NULL") == 0
    assert scalar("SELECT COUNT(*) FROM visit_sub_place_status") == 0


def test_a_spot_that_is_the_place_itself_takes_the_place_name_and_undoes(db):
    for n in range(2):
        visit(n + 1, points(0, 40, metres=100, day=n))
    scan.scan()
    (item,) = items("new_spot")
    done = act(item["id"], "mark_main")
    assert scalar("SELECT sp.name || '/' || t.name FROM sub_places sp JOIN sub_place_types t ON t.id = sp.type_id") == "Park/main"
    undo(done["action_id"])
    assert scalar("SELECT COUNT(*) FROM sub_places WHERE archived_at IS NULL") == 0


def test_a_dismissed_spot_is_not_raised_again_and_a_named_one_closes(db):
    visit(1, points(0, 20))
    visit(2, points(0, 20, day=1))
    scan.scan()
    act(items("new_spot")[0]["id"], "dismiss", {"reason": "not_a_place"})
    scan.scan()
    assert items("new_spot") == []
    visit(3, points(0, 20, metres=200, day=2))
    visit(4, points(0, 20, metres=200, day=3))
    scan.scan()
    assert len(items("new_spot")) == 1
    subs_table.insert(SubPlaceRecord(known_place_id=1, name="Kiosk", latitude=200 * M, longitude=0.0, radius_m=30))
    scan.scan()
    assert items("new_spot") == []


def test_a_circle_that_keeps_missing_is_widened_and_restored(db):
    sub = subs_table.insert(SubPlaceRecord(known_place_id=1, name="Cafe", latitude=0.0, longitude=0.0, radius_m=30))
    for n in range(3):
        visit(n + 1, points(0, 20, metres=38, day=n))
    scan.scan()
    (item,) = items("spot_fit")
    assert items("new_spot") == []                  # just outside a circle is that circle's business
    done = act(item["id"], "widen")
    assert scalar("SELECT radius_m FROM sub_places WHERE id = ?", sub) == 40
    assert scalar(ACTIVE_ROWS) == 3
    undo(done["action_id"])
    assert scalar("SELECT radius_m FROM sub_places WHERE id = ?", sub) == 30
    assert scalar(ACTIVE_ROWS) == 0
    subs_table.update(sub, radius_m=35)
    with pytest.raises(Conflict):
        act(item["id"], "widen")


def test_time_another_sub_place_already_has_is_not_a_reason_to_widen(db):
    subs_table.insert(SubPlaceRecord(known_place_id=1, name="Cafe", latitude=0.0, longitude=0.0, radius_m=30))
    subs_table.insert(SubPlaceRecord(known_place_id=1, name="Bench", latitude=38 * M, longitude=0.0, radius_m=30))
    for n in range(3):
        visit(n + 1, points(0, 20, metres=38, day=n))
    scan.scan()
    assert items("spot_fit") == []


def move_between(metres_towards):
    """Back and forth between Park (at 0) and Kiosk (at 300 m), stopping ``metres_towards`` the other one."""
    for n, place in enumerate((1, 2, 1, 2)):
        at_m = metres_towards if place == 1 else 300 - metres_towards
        visit(n + 10, points(n * 15, n * 15 + 10, metres=at_m), place=place)


def test_places_you_move_between_are_suggested_until_merged(db):
    with connection.get_conn() as conn:
        conn.execute("INSERT INTO known_places VALUES (2, 'Kiosk', ?, 0, 500, NULL, NULL)", (300 * M,))
    move_between(metres_towards=200)
    scan.scan()
    assert len(items("place_overlap")) == 1
    with connection.get_conn() as conn:
        conn.execute("UPDATE known_places SET merged_into = 1 WHERE id = 2")
    scan.scan()
    assert items("place_overlap") == []


def neighbour(metres, place_id=2, radius=500):
    with connection.get_conn() as conn:
        conn.execute("INSERT INTO known_places VALUES (?, 'Kiosk', ?, 0, ?, NULL, NULL)", (place_id, metres * M, radius))


def radius_of(place_id=1):
    return scalar("SELECT radius_m FROM known_places WHERE id = ?", place_id)


def test_an_oversized_place_is_shrunk_and_restored(db):
    neighbour(600)
    for n in range(2):
        visit(n + 1, points(0, 20, metres=40, day=n))
    scan.scan()
    (item,) = items("place_radius")
    done = act(item["id"], "shrink")
    assert radius_of() == 300          # half of the 600 m between two 500 m circles
    scan.scan()
    assert items("place_radius") == []
    undo(done["action_id"])
    assert radius_of() == 500


def test_a_place_is_never_shrunk_past_where_you_stop(db):
    neighbour(300)
    for n in range(2):
        visit(n + 1, points(0, 20, metres=-330, day=n))      # stops on the far side from the neighbour
    scan.scan()
    (item,) = items("place_radius")
    assert act(item["id"], "shrink") and radius_of() == 375  # 330 + 25 spare, rounded up


def test_no_radius_card_without_a_neighbour(db):
    for n in range(2):
        visit(n + 1, points(0, 20, day=n))
    scan.scan()
    assert items("place_radius") == []


def stops_on(days, metres=40):
    for n in range(days):
        visit(n + 1, points(0, 20, metres=metres, day=n))
    scan.scan()
    return items("place_radius")


def test_a_place_stopped_at_on_many_days_is_cut_to_size_without_a_neighbour(db):
    (item,) = stops_on(5)
    p = json.loads(item["payload"])
    assert (p["new_radius_m"], p["days"], p["neighbours"], p["further_pct"]) == (150, 5, [], 0)
    done = act(item["id"], "shrink")
    assert radius_of() == 150
    scan.scan()
    assert items("place_radius") == []
    undo(done["action_id"])
    scan.scan()
    assert len(items("place_radius")) + len(items("place_radius", "resolved")) == 1      # never a second card


def test_four_days_are_too_few_without_a_neighbour(db):
    assert stops_on(4) == []


def test_a_place_walked_about_in_is_not_cut(db):
    for n in range(5):
        walk = [q for i, m in enumerate(range(200, 461, 20)) for q in points(30 + i, 30 + i, metres=m, day=n)]
        visit(n + 1, points(0, 20, metres=40, day=n) + walk)          # never still beyond 150 m, but often there
    scan.scan()
    assert items("place_radius") == []


def test_places_that_shrink_apart_are_shrunk_not_merged(db):
    neighbour(300)
    move_between(metres_towards=0)
    scan.scan()
    assert len(items("place_radius")) == 2 and items("place_overlap") == []


def test_stops_outside_the_circle_do_not_count_for_the_place(db):
    neighbour(600)
    for n in range(2):
        visit(n + 1, points(0, 20, metres=40, day=n) + points(30, 70, metres=-900, day=n))
    scan.scan()
    assert items("new_spot") and all(json.loads(i["payload"])["latitude"] > -600 * M for i in items("new_spot"))
    (item,) = items("place_radius")
    assert act(item["id"], "shrink") and radius_of() == 300


def test_two_spots_close_together_each_keep_their_own_card(db):
    for n in range(2):
        visit(n * 2 + 1, points(0, 40, metres=100, day=n * 2))
        visit(n * 2 + 2, points(0, 31, metres=145, day=n * 2 + 1))
    for _ in range(2):
        scan.scan()
        lats = sorted(json.loads(i["payload"])["latitude"] for i in items("new_spot"))
        assert [round(x / M) for x in lats] == [100, 145]


def pin():
    return round(scalar("SELECT latitude FROM known_places WHERE id = 1") / M)


def test_a_pin_away_from_where_the_time_goes_is_moved_and_put_back(db):
    for n in range(2):
        visit(n + 1, points(0, 40, metres=200, day=n))
    scan.scan()
    (item,) = items("place_pin")
    done = act(item["id"], "move_pin")
    assert (pin(), radius_of()) == (200, 500)
    scan.scan()
    assert items("place_pin") == []
    undo(done["action_id"])
    assert (pin(), radius_of()) == (0, 500)


def test_a_moved_pin_widens_only_to_keep_every_stop_and_stales_the_shrink_card(db):
    neighbour(600)
    for n in range(2):
        visit(n + 1, points(0, 60, metres=150, day=n) + points(70, 85, metres=-220, day=n))
    scan.scan()
    (move,), (shrink,) = items("place_pin"), items("place_radius")
    act(move["id"], "move_pin")
    assert (pin(), radius_of()) == (150, 500)
    with pytest.raises(Conflict):
        act(shrink["id"], "shrink")


@pytest.mark.parametrize("first, second, other", [
    (30, 30, None),        # the pin is near enough
    (200, -200, None),     # time split between two spots
    (400, 400, 430),       # the spot belongs to the neighbouring pin
])
def test_pins_that_are_left_alone(db, first, second, other):
    if other:
        neighbour(other)
    visit(1, points(0, 40, metres=first))
    visit(2, points(0, 40, metres=second, day=1))
    scan.scan()
    assert items("place_pin") == []


def test_suggestions_can_be_switched_off(db):
    with patch.object(general, "SUB_PLACE_SUGGESTIONS", "off"):
        assert scan.scan() == {"mode": "off"}
