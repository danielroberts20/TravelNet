"""The travel log (L19): a day's journeys, and saying how any of them was travelled. All data is invented."""
from datetime import timedelta

import pytest

from database.ml import travel_log
from database.review import ml_journey_mode as cards
from database.review import service
from ml.features import journeys
from ml.features.common import iso
from test_journeys import DRIVE, NOW, T0, build, db, fly, items, put, rows  # noqa: F401  (db is a fixture)

DAY = T0.date().isoformat()


@pytest.fixture
def log_db(db):  # noqa: F811
    from database.location.noise.table import table as noise
    from database.location.table import table as shortcuts
    shortcuts.init()
    noise.init_unified_clean_view()
    return db


def one(conn):
    return rows(conn)[0]


def say(conn, mode, modes=None):
    r = one(conn)
    return cards.label(conn, r["start_ts"], r["end_ts"], mode, modes)


def live(conn):
    return [r[0] for r in conn.execute("SELECT value FROM ml_labels WHERE superseded_by IS NULL")]


def test_a_day_of_journeys_and_the_days_either_side(log_db):
    for day in (0, 2, 5):
        put(log_db, ("still", 5), DRIVE, ("still", 10), start=T0 + timedelta(days=day))
    journeys.rebuild(log_db, now=T0 + timedelta(days=8))
    out = travel_log.day(log_db)                                  # no date: the latest day with a journey
    assert (out["date"], out["previous"], out["next"]) == (
        (T0 + timedelta(days=5)).date().isoformat(), (T0 + timedelta(days=2)).date().isoformat(), None)
    middle = travel_log.day(log_db, (T0 + timedelta(days=2)).date().isoformat())
    assert (middle["previous"], middle["next"]) == (DAY, (T0 + timedelta(days=5)).date().isoformat())
    journey = middle["journeys"][0]
    assert journey["mode"] == "road" and journey["source"] == "rule" and journey["correctable"]
    assert len(journey["track"]) > 1 and middle["track"] and journey["start"] < journey["end"]
    empty = travel_log.day(log_db, (T0 + timedelta(days=1)).date().isoformat())
    assert empty["journeys"] == [] and empty["previous"] == DAY


def test_a_day_is_unfinished_until_every_journey_is_answered(log_db):
    put(log_db, ("still", 5), DRIVE, ("still", 10))
    build(log_db)
    assert travel_log.day(log_db)["unfinished"] == [{"date": DAY, "left": 1}]
    done = say(log_db, "bus")
    assert travel_log.day(log_db)["unfinished"] == []
    service.undo(log_db, done["action_id"])
    assert travel_log.day(log_db)["unfinished"] == [{"date": DAY, "left": 1}]


def test_no_journeys_at_all_and_a_date_that_does_not_exist(log_db):
    assert travel_log.day(log_db)["date"] is None
    with pytest.raises(ValueError):
        travel_log.day(log_db, "2030-13-40")


def test_any_journey_can_be_labelled_without_using_up_the_weekly_cap(log_db):
    put(log_db, ("still", 5), DRIVE, ("still", 10))
    build(log_db)
    done = say(log_db, "bus")
    assert (one(log_db)["mode"], one(log_db)["source"]) == ("bus", "label")
    item = items(log_db)[0]
    assert item["status"] == "resolved" and item["resolution"] == "Bus"
    assert cards.raise_cards(log_db, NOW) == 0                    # already answered: not asked again
    put(log_db, ("still", 5), DRIVE, ("still", 10), start=T0 + timedelta(hours=5))
    build(log_db)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(cards, "get_value", lambda key, default=None: 1)
        assert cards.raise_cards(log_db, NOW) == 1                # the log's card is not one of the week's
    service.undo(log_db, done["action_id"])
    assert live(log_db) == [] and one(log_db)["source"] == "rule"
    assert items(log_db)[0]["status"] == "open"


def test_a_wrong_answer_is_changed_and_undo_brings_it_back(log_db):
    put(log_db, ("still", 5), DRIVE, ("still", 10))
    build(log_db)
    cards.raise_cards(log_db, NOW)
    service.perform(log_db, items(log_db)[0]["id"], "mode_car")
    changed = say(log_db, "mixed", ["train", "walk"])
    assert len(items(log_db)) == 1 and live(log_db) == ["mixed"]
    journey = travel_log.day(log_db, DAY)["journeys"][0]
    assert journey["mode"] == "mixed" and journey["modes"] == ["walk", "train"]
    service.undo(log_db, changed["action_id"])
    assert live(log_db) == ["car"] and one(log_db)["mode"] == "car"
    item = items(log_db)[0]
    assert (item["status"], item["resolution"]) == ("resolved", "Car or taxi")


def test_a_snoozed_or_dismissed_card_is_answered_too(log_db):
    put(log_db, ("still", 5), DRIVE, ("still", 10))
    build(log_db)
    cards.raise_cards(log_db, NOW)
    item_id = items(log_db)[0]["id"]
    service.perform(log_db, item_id, "snooze", {"until": "7d"})
    say(log_db, "train")
    item = items(log_db)[0]
    assert (item["status"], item["snoozed_until"]) == ("resolved", None) and live(log_db) == ["train"]


def test_answers_that_cannot_be_given_change_nothing(log_db):
    put(log_db, ("still", 5), DRIVE, ("still", 10))
    build(log_db)
    for mode, modes in (("teleport", None), ("mixed", None), ("mixed", ["bus"])):
        with pytest.raises(ValueError):
            say(log_db, mode, modes)
    with pytest.raises(service.NotFound):
        cards.label(log_db, iso((T0 + timedelta(days=3)).timestamp()), iso((T0 + timedelta(days=3, hours=1)).timestamp()),
                    "bus")
    assert items(log_db) == [] and live(log_db) == []


def test_a_recorded_flight_has_no_line_and_cannot_be_relabelled(log_db):
    put(log_db, ("still", 5))
    fly(log_db, T0 + timedelta(hours=1), T0 + timedelta(hours=3), 800)
    build(log_db)
    journey = next(j for j in travel_log.day(log_db, DAY)["journeys"] if j["mode"] == "flight")
    assert journey["track"] == [] and not journey["correctable"]
    with pytest.raises(ValueError):
        cards.label(log_db, journey["start_ts"], journey["end_ts"], "car")


def test_the_routes_answer_and_refuse(log_db):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from auth import require_upload_token
    from upload.location.router import router

    app = FastAPI()
    app.include_router(router, prefix="/upload/location")
    app.dependency_overrides[require_upload_token] = lambda: None
    client = TestClient(app)
    put(log_db, ("still", 5), DRIVE, ("still", 10))
    build(log_db)
    journey = client.get("/upload/location/journeys", params={"date": DAY}).json()["journeys"][0]
    answer = {"start_ts": journey["start_ts"], "end_ts": journey["end_ts"], "mode": "bus"}
    assert client.post("/upload/location/journeys/label", json=answer).json()["action_id"]
    assert client.get("/upload/location/journeys").json()["journeys"][0]["source"] == "label"
    assert client.post("/upload/location/journeys/label", json={**answer, "mode": "rocket"}).status_code == 400
    assert client.post("/upload/location/journeys/label", json={**answer, "start_ts": "2030-04-01T00:00:00Z",
                                                              "end_ts": "2030-04-01T01:00:00Z"}).status_code == 404
    assert client.get("/upload/location/journeys", params={"date": "2030-13-40"}).status_code == 400
