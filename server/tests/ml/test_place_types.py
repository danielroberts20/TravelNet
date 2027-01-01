"""The place types (loc_place_types) and their review cards. Invented places and coordinates only."""
import json
import sqlite3
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest

import database.connection as connection
from database.review import ml_place_type as cards, service
from database.review.queue import table as queue
from ml.core import runner
from ml.location.place_types import data, model
from ml.location.place_types.spec import SPEC

M = 1 / 111_195                     # one metre of latitude in degrees
BASE = (10.0, -150.0)
NOW = datetime(2030, 3, 1, tzinfo=timezone.utc)


def day(n: int) -> str:
    return (datetime(2030, 1, 1) + timedelta(days=n)).strftime("%Y-%m-%d")


@pytest.fixture
def db(tmp_path):
    from database.location.known_places.table import table as places
    from database.location.sub_places.table import table as subs
    from database.ml.correlations import table as runs
    from database.ml.features import table as features
    from database.ml.model_store import table as framework
    from database.ml.place_types import table as types
    from database.places.table import table as geo
    from database.review.actions import table as actions
    from database.transaction.table import table as money
    with patch.object(connection, "DB_FILE", tmp_path / "t.db"):
        for t in (geo, places, subs, runs, framework, features, types, queue, actions, money):
            t.init()
        conn = sqlite3.connect(tmp_path / "t.db")
        conn.row_factory = sqlite3.Row
        yield conn
        conn.close()


def add_place(conn, place_id, label):
    conn.execute("INSERT INTO known_places (id, label, latitude, longitude, radius_m, first_seen) VALUES (?, ?, ?, ?, 100, ?)",
                 (place_id, label, BASE[0] + place_id * 1000 * M, BASE[1], f"{day(0)}T00:00:00Z"))
    conn.commit()


def add_stops(conn, place_id, days, hour=10, mins=30):
    for n in days:
        conn.execute(
            "INSERT INTO ml_stay_points (start_ts, end_ts, local_date, tz, lat, lon, spread_m, n_points, duration_mins, "
            "known_place_id, feature_version) VALUES (?, ?, ?, 'UTC', ?, ?, 5, 10, ?, ?, 3)",
            (f"{day(n)}T{hour:02d}:{place_id % 60:02d}:00Z", f"{day(n)}T{hour:02d}:59:00Z", day(n),
             BASE[0] + place_id * 1000 * M, BASE[1], mins, place_id))
    conn.commit()


def add_nights(conn, place_id, days):
    for n in days:
        conn.execute("INSERT OR REPLACE INTO ml_day_facts (date, base_place_id, base_lat, base_lon, base_carried, "
                     "was_in_transit, feature_version) VALUES (?, ?, ?, ?, 0, 0, 3)",
                     (day(n), place_id, BASE[0] + place_id * 1000 * M, BASE[1]))
    conn.commit()


def town(conn):
    """A home, a cafe by its name, and a spot nothing says anything about."""
    for place_id, label in ((1, "Flat"), (2, "Blue Door Cafe"), (3, "Corner")):
        add_place(conn, place_id, label)
    add_nights(conn, 1, range(10))
    add_stops(conn, 1, range(10), hour=20, mins=600)
    add_stops(conn, 2, range(0, 10, 2))
    add_stops(conn, 3, [4])


def daily(conn):
    return runner.run_daily(conn=conn, as_of=NOW, models=[SPEC])[SPEC.name]


def families(conn):
    return {r["known_place_id"]: (r["family"], r["source"]) for r in data.current(conn).values()}


def items(conn, status="open"):
    return [dict(r) for r in conn.execute("SELECT * FROM review_queue WHERE kind = ? AND status = ?", (cards.KIND, status))]


def answer(conn, item, value):
    return service.perform(conn, item["id"], f"family_{value}", {})


def label(conn, place, value):
    conn.execute("INSERT INTO ml_labels (kind, ref_key, entity_id, value, source) VALUES (?, ?, ?, ?, 'manual')",
                 (data.KIND, str(place), place, value))
    conn.commit()


def test_every_seeded_and_added_sub_place_type_has_a_family():
    from database.location.sub_places.table import DEFAULT_TYPES
    added = ("house", "meeting place", "public transport", "recreation", "office", "fast food", "store")
    for name in [n for _, n in DEFAULT_TYPES] + list(added):
        assert model.TYPE_FAMILY[name] in model.FAMILIES, name
    assert "main" not in model.TYPE_FAMILY


@pytest.mark.parametrize("name, family", [
    ("Harbour Car Park", "transport"), ("North Park", "outdoors"), ("Sam's House", "social"),
    ("The Tin Whistle Pub", "food"), ("Barrow Road", ""), ("City Museum", "culture"), ("Inner Lane", "")])
def test_name_words_match_whole_words(name, family):
    assert model.name_family(name) == family


def evidence(**kw):
    row = {"nights": 0, "n_stays": 3, "geo_family": "", "geo_weak": 0, "type_family": "", "type_share": 0,
           "type_house": 0, "name_family": "", "pay_family": ""}
    return {**row, **kw}


def test_rule_order_and_limits():
    assert model.rule(evidence(nights=5, type_family="food", type_share=1))[:2] == ("sleep", 0.95)
    assert model.rule(evidence(nights=1, geo_family="transport"))[0] == "transport"      # a wait, not a home
    assert model.rule(evidence(nights=2, geo_family="transport", name_family="sleep"))[0] == "sleep"
    assert model.rule(evidence(type_family="food", type_share=0.2, name_family="transport"))[0] == "transport"
    assert model.rule(evidence(type_family="food", type_share=0.2))[:2] == ("food", 0.5)
    assert model.rule(evidence(type_family="sleep", type_house=1, type_share=1))[0] == "social"
    assert model.rule(evidence(geo_family="transport", geo_weak=1, name_family="outdoors"))[0] == "outdoors"
    assert model.rule(evidence())[:2] == ("", 0.0)
    assert model.rule(evidence(n_stays=1, geo_family="food"))[1] <= model.ONE_VISIT_CAP


def test_daily_run_stores_the_rule_and_keeps_history(db):
    town(db)
    assert daily(db) == "simple"
    assert families(db) == {1: ("sleep", "rule"), 2: ("food", "rule")}
    status = db.execute("SELECT * FROM ml_model_status WHERE model = ?", (SPEC.name,)).fetchone()
    assert status["can_train"] == 0 and "0 places answered" in status["reason"]
    daily(db)
    assert db.execute("SELECT COUNT(*) FROM ml_place_types").fetchone()[0] == 2         # nothing changed, no new rows
    label(db, 2, "social")
    daily(db)
    assert families(db)[2] == ("social", "label")
    rows = db.execute("SELECT family, valid_to FROM ml_place_types WHERE known_place_id = 2 ORDER BY id").fetchall()
    assert [r["family"] for r in rows] == ["food", "social"] and rows[0]["valid_to"] and rows[1]["valid_to"] is None


def test_a_merged_place_hands_its_answer_on(db):
    town(db)
    label(db, 3, "outdoors")
    db.execute("UPDATE known_places SET merged_into = 2 WHERE id = 3")
    daily(db)
    assert families(db)[2] == ("outdoors", "label") and 3 not in families(db)


def test_cards_answer_and_undo(db):
    town(db)
    daily(db)
    assert cards.raise_cards(db, NOW)["raised"] == 3
    assert cards.raise_cards(db, NOW)["raised"] == 0
    by_place = {json.loads(i["payload"])["known_place_id"]: i for i in items(db)}
    ex = service.annotate(db, by_place[2]["id"], force=True)
    assert ex["suggestion"]["action"] == "family_food"
    assert [a["label"] for a in ex["actions"] if a.get("chip")] == [cards.NAMES[a] for a in model.ANSWERS]

    out = answer(db, by_place[2], "social")
    assert families(db)[2] == ("social", "label") and data.labels(db) == {2: "social"}
    service.undo(db, out["action_id"])
    assert families(db)[2] == ("food", "rule") and data.labels(db) == {}


def test_weekly_cap_and_zero(db):
    town(db)
    with patch.object(cards, "get_value", lambda key, default: {"LOC_PLACE_TYPE_CARDS_PER_WEEK": 0}.get(key, default)):
        assert cards.raise_cards(db, NOW)["raised"] == 0
    with patch.object(cards, "get_value", lambda key, default: 1):
        assert cards.raise_cards(db, NOW)["raised"] == 1


def test_choose_spreads_guesses_and_prefers_places_seen_twice():
    def p(i, guess, stays):
        return {"known_place_id": i, "guess": guess, "stays": stays, "days": stays}
    chosen = cards.choose([p(1, "food", 9), p(2, "food", 8), p(3, "work", 2), p(4, "culture", 1)], [], {}, 3)
    assert [c["known_place_id"] for c in chosen] == [1, 3, 2]


def synthetic(n_each=14, seed=3):
    """Places of three families that differ by when they are visited, with no other evidence."""
    rng = np.random.default_rng(seed)
    rows, place = [], 0
    for family, hour, mins in (("food", 12, 40), ("work", 9, 480), ("outdoors", 18, 80)):
        for _ in range(n_each):
            place += 1
            angle = 2 * np.pi * (hour + rng.normal(0, 0.5)) / 24
            rows.append({c: 0 for c in model.COLUMNS} | {c: "" for c in model.TEXT_COLUMNS} | {
                "date": day(place % 30), "place": place, "n_stays": 4, "n_days": 4,
                "med_mins": max(5, rng.normal(mins, mins / 10)), "total_hours": mins / 15,
                "arrive_sin": np.sin(angle), "arrive_cos": np.cos(angle), "label": family, "feature_version": 3})
    return pd.DataFrame(rows, columns=model.COLUMNS)


def test_classifier_beats_a_rule_with_nothing_to_go_on(tmp_path):
    places = synthetic()
    out = model.train({"places": places}, tmp_path)
    assert out.scores["family_match"] > 0.9 and out.simple_scores["family_match"] == 0
    after_csv = places.replace({"": np.nan})                       # what the PC reads back from the job folder
    rows = model.predict(tmp_path / out.artefact, {"places": after_csv})
    assert len(rows) == len(places) and {r["source"] for r in rows} == {"model"}


def test_families_not_learned_stay_with_the_rule(tmp_path):
    places = synthetic()
    out = model.train({"places": places}, tmp_path)
    bed = places.iloc[[0]].assign(nights=5, label="")
    assert model.predict(tmp_path / out.artefact, {"places": bed})[0] | {"confidence": 0} == {
        "known_place_id": 1, "family": "sleep", "confidence": 0, "source": "rule"}


def test_training_needs_three_families(tmp_path):
    with pytest.raises(ValueError):
        model.train({"places": synthetic(n_each=9)}, tmp_path)


def test_grouping_is_weekly_and_compared_with_the_last(db):
    for place in range(1, 31):
        add_place(db, place, f"P{place}")
        hour, mins = ((9, 480), (12, 40), (18, 90))[place % 3]
        add_stops(db, place, [place % 7, place % 7 + 7, place % 7 + 14], hour=hour, mins=mins + place % 4)
    first = data.weekly_grouping(db, NOW)
    assert first["groups"] >= 3 and first["agreement"] is None
    assert data.weekly_grouping(db, NOW) is None
    assert data.weekly_grouping(db, NOW + timedelta(days=7))["agreement"] == pytest.approx(1.0)


# --- changing roles ---------------------------------------------------------------------------------------------------

def visits(pattern):
    """(date, slept, long) from a string: s slept, l long day without sleeping, q short visit, ? night unknown."""
    kinds = {"s": (True, True), "l": (False, True), "q": (False, False), "?": (None, False)}
    return [(day(i), *kinds[k]) for i, k in enumerate(pattern)]


@pytest.mark.parametrize("pattern, found", [
    ("ssssssllllllll", ("stopped_sleeping", 6)),
    ("qqqqqqssssssss", ("started_sleeping", 6)),
    ("qqqqqqllllllll", ("started_long_stays", 6)),
    ("llllllqqqqqqqq", ("stopped_long_stays", 6)),
    ("ssssssslllllllllllllllllllllllllllll", ("stopped_sleeping", 7)),        # noticed late, dated rightly
    ("sssssssssssssssssssssssss", None),
    ("slslslslslslslslsl", None),                                           # back and forth is not a change
    ("qqqqqqqqqqqqqqlqqq", None),                                           # one odd day is not one either
    ("sssssslll", None),                                                    # too few days since
    ("ssssss??????????", None)])
def test_role_change_needs_a_clear_lasting_one(pattern, found):
    days = visits(pattern)
    recent_from = day(len(pattern) - 8)
    assert model.role_change(days, recent_from) == (found and (found[0], day(found[1])))


def hostel(conn, worked=range(21, 56)):
    """A hostel slept at for three weeks, then only worked at by day. NOW is day 59."""
    town(conn)
    add_place(conn, 4, "Harbour Hostel")
    add_nights(conn, 4, range(21))
    add_nights(conn, 1, range(21, 59))
    add_stops(conn, 4, range(21), hour=20, mins=600)
    add_stops(conn, 4, worked, hour=9, mins=480)


def change_cards(conn, status="open"):
    return [i for i in items(conn, status) if "change" in json.loads(i["payload"])]


def test_a_change_raises_one_card_and_both_roles_keep_their_dates(db):
    hostel(db)
    daily(db)
    assert families(db)[4] == ("sleep", "rule")
    assert cards.raise_cards(db, NOW)["raised"] >= 1
    cards.raise_cards(db, NOW)
    cards.raise_cards(db, NOW + timedelta(days=1))
    [card] = change_cards(db)
    assert len([i for i in items(db) if json.loads(i["payload"])["known_place_id"] == 4]) == 1
    assert json.loads(card["payload"])["change"] == {"what": "stopped_sleeping", "was": "sleep", "since": day(21)}
    ex = service.annotate(db, card["id"], force=True)
    assert ex["headline"] == "Has Harbour Hostel changed?" and ex["suggestion"]["action"] == "family_work"
    assert "Still sleep" in [a["label"] for a in ex["actions"] if a.get("chip")]
    assert families(db)[4] == ("sleep", "rule")                              # asking changes nothing

    answer(db, card, "work")
    assert families(db)[4] == ("work", "label")
    rows = db.execute("SELECT family, valid_from, valid_to FROM ml_place_types WHERE known_place_id = 4 ORDER BY id"
                      ).fetchall()
    assert [(r["family"], r["valid_to"]) for r in rows] == [("sleep", f"{day(21)}T00:00:00Z"), ("work", None)]
    assert rows[1]["valid_from"] == f"{day(21)}T00:00:00Z"
    assert data.roles(db, 4) == [{"family": "sleep", "from": None, "to": day(21)},
                                 {"family": "work", "from": day(21), "to": None}]
    assert data.role_on(db, 4, day(20)) == "sleep" and data.role_on(db, 4, day(21)) == "work"
    row = data.build(db, NOW)["places"].set_index("place").loc[4]
    assert row["n_days"] == 35 and row["nights"] == 0                        # described by the visits since

    for week in range(6):
        daily(db)
        cards.raise_cards(db, NOW + timedelta(weeks=week))
    assert families(db)[4] == ("work", "label") and not change_cards(db)


def test_still_the_same_is_not_asked_again_and_undo_removes_a_change(db):
    hostel(db)
    daily(db)
    cards.raise_cards(db, NOW)
    [card] = change_cards(db)
    out = answer(db, card, "sleep")
    assert data.roles(db, 4) == [{"family": "sleep", "from": None, "to": None}]
    cards.raise_cards(db, NOW + timedelta(weeks=2))
    assert not change_cards(db)

    service.undo(db, out["action_id"])
    [card] = change_cards(db)
    out = answer(db, card, "work")
    assert len(data.roles(db, 4)) == 2
    service.undo(db, out["action_id"])
    assert data.roles(db, 4) == [{"family": "sleep", "from": None, "to": None}]
    assert families(db)[4] == ("sleep", "rule")


def test_a_labelled_place_changes_too_and_keeps_the_old_role_when_the_guess_moved_first(db):
    hostel(db)
    label(db, 4, "sleep")
    daily(db)
    cards.raise_cards(db, NOW)
    [card] = change_cards(db)
    db.execute("UPDATE ml_place_types SET family = 'social' WHERE known_place_id = 4 AND valid_to IS NULL")
    answer(db, card, "work")
    rows = db.execute("SELECT family FROM ml_place_types WHERE known_place_id = 4 AND valid_to = ?",
                      (f"{day(21)}T00:00:00Z",)).fetchall()
    assert [r["family"] for r in rows] == ["sleep"]


def test_an_open_change_card_closes_if_the_behaviour_goes_back(db):
    hostel(db, worked=range(21, 40))
    daily(db)
    cards.raise_cards(db, NOW)
    assert len(change_cards(db)) == 1
    add_stops(db, 4, range(59, 90), hour=20, mins=600)
    add_nights(db, 4, range(59, 91))
    cards.raise_cards(db, NOW + timedelta(days=32))
    assert not change_cards(db)
