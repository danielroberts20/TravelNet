"""Flights seen in the location track: finding them, matching recorded ones and the Review card. Invented trips only."""

from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pytest

import database.connection as connection
from database.flights import detect
from database.flights.airports import build_record
from database.flights.table import table as flights_table
from database.review import detected_flight, service
from database.review.actions import table as actions_table
from database.review.queue import table as queue
from database.review.registry import Conflict

LHR, EDI, CDG, FCO = (51.4700, -0.4543), (55.9500, -3.3725), (49.0097, 2.5479), (41.8003, 12.2389)
T0 = datetime(2026, 3, 1, 8, tzinfo=timezone.utc)


def at(mins):
    return (T0 + timedelta(minutes=mins)).strftime("%Y-%m-%dT%H:%M:%SZ")


@pytest.fixture
def db(tmp_path):
    with patch.object(connection, "DB_FILE", tmp_path / "t.db"), \
         patch("prefect.deployments.run_deployment") as rerun:
        with connection.get_conn() as conn:
            conn.execute("CREATE TABLE location_overland_cleaned (timestamp TEXT, latitude REAL, longitude REAL)")
        for t in (flights_table, queue, actions_table):
            t.init()
        yield rerun


def fixes(*points):
    """(minute, (lat, lon)) pairs."""
    with connection.get_conn() as conn:
        conn.executemany("INSERT INTO location_overland_cleaned VALUES (?, ?, ?)",
                         [(at(m), p[0], p[1]) for m, p in points])


def flown(start=LHR, end=EDI, took=80, leave=60):
    """A still hour, a gap while flying, then another still hour."""
    fixes(*[(m, start) for m in range(0, leave + 1, 10)])
    fixes(*[(m, end) for m in range(leave + took, leave + took + 61, 10)])


def moves():
    with connection.get_conn() as conn:
        return detect.find_moves(conn)


def scan():
    return detected_flight.scan()


def recorded():
    with connection.get_conn() as conn:
        return [dict(r) for r in conn.execute("SELECT * FROM flights ORDER BY departed_at")]


def cards(status="open"):
    with connection.get_conn() as conn:
        return queue.list(domain="location", kind="detected_flight", status=status)


def add(origin, dest, departed_min, arrived_min, **extra):
    flights_table.insert(build_record(origin, dest, at(departed_min), at(arrived_min), **extra))


def act(action, params=None):
    with connection.get_conn() as conn:
        return service.perform(conn, cards()[0]["id"], action, params or {})


def undo(action_id):
    with connection.get_conn() as conn:
        service.undo(conn, action_id)


def offered():
    return [a["id"] for a in cards()[0]["explanation"]["actions"]]


# ── finding ─────────────────────────────────────────────────────────────────────────────────────────────────────────

def test_a_short_flight_under_two_hours_is_found(db):
    flown()
    [move] = moves()
    assert (move["start_ts"], move["end_ts"]) == (at(60), at(140))
    assert 500 < move["distance_km"] < 560


def test_a_drive_with_the_phone_off_is_not(db):
    flown(took=360)
    assert moves() == []


def test_a_short_fast_hop_is_not(db):
    fixes((0, LHR), (10, (52.4, -0.45)), (60, (52.4, -0.45)))
    assert moves() == []


def test_one_bad_fix_out_and_back_is_not(db):
    fixes((0, LHR), (10, FCO), (20, LHR), (80, LHR))
    assert moves() == []


def test_fixes_in_flight_make_one_move(db):
    fixes((0, LHR), (30, LHR), (60, (49.5, 1.0)), (90, (46.5, 6.0)), (150, FCO), (200, FCO))
    [move] = moves()
    assert (move["start_ts"], move["end_ts"]) == (at(30), at(150))


def test_a_layover_splits_two_flights(db):
    fixes((0, EDI), (10, EDI), (80, LHR), (130, LHR), (170, LHR), (300, FCO), (360, FCO))
    assert [(m["start_ts"], m["end_ts"]) for m in moves()] == [(at(10), at(80)), (at(170), at(300))]


def test_a_flight_still_in_the_air_waits(db):
    fixes((0, LHR), (10, LHR), (60, (46.5, 6.0)))
    assert moves() == []


# ── matching and raising ────────────────────────────────────────────────────────────────────────────────────────────

def test_a_move_becomes_a_card_and_writes_no_flight(db):
    flown()
    assert scan() == {"found": 1, "matched": 0, "raised": 1, "closed": 0}
    assert recorded() == []
    ex = cards()[0]["explanation"]
    assert ex["headline"] == "Did you fly from London (LHR) to Edinburgh (EDI)?"
    assert offered()[:3] == ["add_flight", "edit_flight", "not_a_flight"]
    assert scan()["raised"] == 0


def test_a_recorded_flight_raises_nothing(db):
    flown()
    add("LHR", "EDI", 40, 120)          # scheduled times, a little off the track
    assert scan() == {"found": 1, "matched": 1, "raised": 0, "closed": 0}


def test_an_overlapping_cancelled_entry_does_not_hide_the_real_flight(db):
    flown(LHR, FCO, took=150, leave=400)
    add("CDG", "FCO", 30, 410)          # never taken: another departure city, times overlapping by minutes
    assert scan()["raised"] == 1
    assert offered()[:4] == ["replace_entry", "add_flight", "edit_flight", "not_a_flight"]


def test_the_other_leg_of_a_connection_is_not_a_partial_match(db):
    fixes((0, EDI), (10, EDI), (80, LHR), (130, LHR), (170, LHR), (300, FCO), (360, FCO))
    add("EDI", "LHR", 10, 80)
    assert scan() == {"found": 2, "matched": 1, "raised": 1, "closed": 0}
    assert "replace_entry" not in offered()


def test_a_flight_added_by_hand_closes_the_card(db):
    flown()
    scan()
    add("LHR", "EDI", 60, 140)
    with connection.get_conn() as conn:
        assert detected_flight.close_matched(conn) == 1
    assert cards() == []


# ── answering ───────────────────────────────────────────────────────────────────────────────────────────────────────

def test_yes_adds_the_flight_reruns_the_models_and_undoes(db):
    flown()
    scan()
    out = act("add_flight")
    [flight] = recorded()
    assert (flight["origin_iata"], flight["destination_iata"], flight["source"]) == ("LHR", "EDI", "detected")
    assert (flight["departed_at"], flight["arrived_at"]) == (at(60), at(140))
    db.assert_called_once_with(detected_flight.LOCATION_DAILY, parameters={"since": "2026-02-28"}, timeout=0)
    undo(out["action_id"])
    assert recorded() == [] and len(cards()) == 1 and db.call_count == 2


def test_fix_details_reads_times_as_local_at_each_airport(db):
    flown(LHR, FCO, took=150)
    scan()
    act("edit_flight", {"origin_iata": "lhr", "destination_iata": "FCO", "departed_at": "2026-03-01T09:00",
                        "arrived_at": "2026-03-01T12:30", "airline": "Example Air"})
    [flight] = recorded()
    assert (flight["departed_at"], flight["arrived_at"]) == ("2026-03-01T09:00:00Z", "2026-03-01T11:30:00Z")
    assert flight["airline"] == "Example Air"


def test_bad_details_add_nothing(db):
    flown()
    scan()
    for params in ({}, {"origin_iata": "ZZZ", "destination_iata": "EDI", "departed_at": at(0), "arrived_at": at(60)},
                   {"origin_iata": "LHR", "destination_iata": "EDI", "departed_at": at(60), "arrived_at": at(0)}):
        with pytest.raises(ValueError):
            act("edit_flight", params)
    assert recorded() == [] and len(cards()) == 1


def test_not_a_flight_stays_rejected(db):
    flown()
    scan()
    act("not_a_flight")
    assert scan() == {"found": 1, "matched": 0, "raised": 0, "closed": 0}
    assert recorded() == [] and cards() == []


def test_replacing_an_entry_keeps_its_id_and_undo_restores_it(db):
    flown(LHR, FCO, took=150, leave=400)
    add("CDG", "FCO", 30, 410, flight_number="EX1")
    before = recorded()
    scan()
    out = act("replace_entry", cards()[0]["explanation"]["actions"][0]["defaults"])
    [flight] = recorded()
    assert (flight["id"], flight["origin_iata"], flight["flight_number"]) == (before[0]["id"], "LHR", None)
    undo(out["action_id"])
    assert recorded() == before


def test_undo_leaves_a_flight_changed_since(db):
    flown()
    scan()
    out = act("add_flight")
    with connection.get_conn() as conn:
        conn.execute("UPDATE flights SET notes = 'edited'")
    with pytest.raises(Conflict):
        undo(out["action_id"])
    assert len(recorded()) == 1


def test_the_upload_route_stores_the_flight_and_closes_its_card(db):
    from upload.flight.router import FlightUpload, upload_flight

    flown()
    scan()
    out = upload_flight(FlightUpload(origin_iata="lhr", destination_iata="edi", departed_at="2026-03-01T09:00",
                                     arrived_at="2026-03-01T10:20"))
    assert (out["inserted"], out["duration_mins"], out["origin"]["city"]) == (True, 80, "London")
    assert cards() == [] and recorded()[0]["source"] == "manual"
