"""The place clusters (loc_place_clusters) and their review cards. Invented places and coordinates only."""
import json
import sqlite3
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest

import database.connection as connection
from database.review import ml_cluster_suggestion as cards, service
from database.review.queue import table as queue
from database.review.registry import Conflict
from ml.core import runner
from ml.location.place_clusters import data, model
from ml.location.place_clusters.spec import SPEC

M = 1 / 111_195                     # one metre of latitude in degrees
BASE = (10.0, -150.0)
NOW = datetime(2030, 3, 1, tzinfo=timezone.utc)


def day(n: int) -> str:
    return (datetime(2030, 1, 1) + timedelta(days=n)).strftime("%Y-%m-%d")


@pytest.fixture
def db(tmp_path):
    from database.location.known_places.table import table as places
    from database.location.sub_places.table import table as subs
    from database.location.visit_sub_place_status.table import table as statuses
    from database.location.visit_sub_places.table import table as visit_subs
    from database.ml.correlations import table as runs
    from database.ml.features import table as features
    from database.ml.model_store import table as framework
    from database.ml.table import table as ml_tables
    from database.places.table import table as geo
    from database.review.actions import table as actions
    from database.transaction.table import table as money
    with patch.object(connection, "DB_FILE", tmp_path / "t.db"), patch.object(data, "MIN_SHOW_DAYS", 1):
        for t in (geo, places, subs, visit_subs, statuses, runs, framework, features, ml_tables, queue, actions, money):
            t.init()
        places.init_cleaned_view()
        conn = sqlite3.connect(tmp_path / "t.db")
        conn.row_factory = sqlite3.Row
        yield conn
        conn.close()


def add_place(conn, place_id, label, north=0.0, radius=150):
    conn.execute("INSERT INTO known_places (id, label, latitude, longitude, radius_m, first_seen) VALUES (?, ?, ?, ?, ?, ?)",
                 (place_id, label, BASE[0] + north * M, BASE[1], radius, f"{day(0)}T00:00:00Z"))
    conn.commit()


def add_stop(conn, n, north, place=None, hour=10):
    """A stop on day n, ``north`` metres from the base point, give or take a few metres."""
    jitter = (n % 3) * 3
    conn.execute(
        "INSERT INTO ml_stay_points (start_ts, end_ts, local_date, tz, lat, lon, spread_m, n_points, duration_mins, "
        "known_place_id, feature_version) VALUES (?, ?, ?, 'UTC', ?, ?, 5, 10, 30, ?, 3)",
        (f"{day(n)}T{hour:02d}:00:00Z", f"{day(n)}T{hour:02d}:30:00Z", day(n), BASE[0] + (north + jitter) * M, BASE[1],
         place))
    conn.execute("INSERT OR IGNORE INTO ml_day_facts (date, country_code, feature_version) VALUES (?, 'zz', 3)", (day(n),))
    conn.commit()


def daily(conn):
    return runner.run_daily(conn=conn, as_of=NOW, models=[SPEC])[SPEC.name]


def stored(conn):
    return {r["id"]: dict(r) for r in conn.execute("SELECT * FROM ml_location_clusters")}


def items(conn, status="open"):
    return [dict(r) for r in conn.execute("SELECT * FROM review_queue WHERE kind = ? AND status = ?", (cards.KIND, status))]


def act(conn, item_id, action, params=None):
    return service.perform(conn, item_id, action, params or {})


# ── grouping and scoring ─────────────────────────────────────────────────────

def frame(rows):
    return pd.DataFrame([(day(n), f"{day(n)}T10:{i % 60:02d}:00Z", BASE[0] + north * M, BASE[1], "zz", place, 3)
                         for i, (n, north, place) in enumerate(rows)], columns=data.COLUMNS)


@pytest.mark.parametrize("method", [model.hdbscan_groups, model.radius_groups])
def test_tight_spots_group_and_a_lone_stop_does_not(method):
    stops = frame([(n, n % 4, "") for n in range(12)] + [(n, 1000 + n % 4, "") for n in range(12, 24)]
                  + [(25, 5000, "")])
    labels = model.group(stops, method)
    assert len(set(labels[:12])) == 1 and len(set(labels[12:24])) == 1 and labels[0] != labels[12]
    assert labels[24] == -1


def test_no_stop_is_far_from_its_group_centre():
    stops = frame([(n, n * 45, "") for n in range(60)])          # a chain 2.7 km long
    labels = model.group(stops)
    for k in set(labels.tolist()) - {-1}:
        group = stops[labels == k]
        away = model.metres(*model.centre(group.lat, group.lon), group.lat.to_numpy(), group.lon.to_numpy())
        assert away.max() <= model.MAX_RADIUS_M


def test_countries_are_grouped_apart():
    stops = frame([(n, (n % 2) * 1000, "") for n in range(40)])
    stops.loc[20:, "country"] = "yy"
    labels = model.group(stops)
    assert len(set(labels.tolist())) == 4 and not set(labels[:20]) & set(labels[20:])


def test_place_match_counts_both_splitting_and_mixing():
    past = ["p1", "p1", "p2", "p2"]
    assert model.place_match(past, [0, 0, 1, 1], ["p1"], [0]) == [1.0]
    assert model.place_match(past, [0, 0, 0, 0], ["p1"], [0]) == [pytest.approx(2 * 3 / (5 + 3))]
    assert model.place_match(past, [0, 0, 1, 1], ["p1"], [-1]) == [pytest.approx(2 / 4)]
    assert model.place_match(past, [0, 0, 1, 1], [""], [-1]) == [1.0]


def test_train_then_predict_joins_a_new_stop(tmp_path):
    rows = [(n, (n % 2) * 1000 + n % 3, f"p{n % 2 + 1}") for n in range(60)]
    result = model.train({"stops": frame(rows)}, tmp_path)
    assert result.scores["place_match"] > 0.9 and result.simple_scores["place_match"] > 0.9
    later = frame(rows + [(61, 2, ""), (62, 700, "")])
    found = {r["start_ts"]: r["cluster"] for r in model.predict(tmp_path / result.artefact, {"stops": later})}
    ts = later.start_ts.tolist()
    assert found[ts[60]] == found[ts[0]] and ts[61] not in found


# ── stored clusters ──────────────────────────────────────────────────────────

def test_ids_stay_when_stops_are_added_and_when_they_are_rebuilt(db):
    for n in range(20):
        add_stop(db, n, 0)
        add_stop(db, n, 1000, hour=14)
    assert daily(db) == "simple"
    first = stored(db)
    assert sorted(c["n_stays"] for c in first.values()) == [20, 20]

    for n in range(20, 24):
        add_stop(db, n, 2000)
    add_stop(db, 24, 0)
    daily(db)
    second = stored(db)
    assert set(first) < set(second) and len(second) == 3
    assert all(second[i]["centroid_lat"] == pytest.approx(first[i]["centroid_lat"], abs=10 * M) for i in first)

    db.execute("UPDATE ml_stay_points SET start_ts = replace(start_ts, ':00:00Z', ':01:00Z')")   # a rebuild
    db.commit()
    daily(db)
    assert set(stored(db)) == set(second)


def test_stops_in_a_merged_place_and_a_sub_place_are_labelled(db):
    add_place(db, 1, "Invented hall")
    add_place(db, 2, "Old hall", north=20)
    db.execute("UPDATE known_places SET merged_into = 1, deleted_at = ? WHERE id = 2", (f"{day(0)}T00:00:00Z",))
    db.execute("INSERT INTO sub_places (id, known_place_id, name, latitude, longitude, radius_m, created_at) "
               "VALUES (7, 1, 'kiosk', ?, ?, 20, ?)", (BASE[0] + 100 * M, BASE[1], day(0)))
    add_stop(db, 0, 0, place=2)
    add_stop(db, 1, 100, place=1)
    assert data.build(db, NOW)["stops"].place.tolist() == ["p1", "s7"]


def test_the_old_member_table_is_replaced(tmp_path):
    from database.ml.table import table as ml_tables
    path = tmp_path / "old.db"
    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE ml_location_cluster_members (overland_id INTEGER, cluster_id INTEGER, created_at TEXT)")
    with patch.object(connection, "DB_FILE", path):
        ml_tables.init()
        ml_tables.init()
    with sqlite3.connect(path) as conn:
        assert [r[1] for r in conn.execute("PRAGMA table_info(ml_location_cluster_members)")] == [
            "cluster_id", "stay_start_ts", "created_at"]
        assert "known_place_id" in [r[1] for r in conn.execute("PRAGMA table_info(ml_location_clusters)")]


# ── review cards ─────────────────────────────────────────────────────────────

def regular_spot(conn, north, place=None, n=8):
    for d in range(n):
        add_stop(conn, d, north, place)


def test_a_new_spot_is_added_as_a_place_and_undone(db):
    regular_spot(db, 3000)
    daily(db)
    assert cards.raise_cards(db, NOW) == {"raised": 1, "closed": 0}
    item = items(db)[0]
    assert json.loads(item["payload"])["type"] == "new"
    done = act(db, item["id"], "rename", {"name": "Invented bakery"})
    assert db.execute("SELECT label FROM known_places").fetchone()[0] == "Invented bakery"
    assert db.execute("SELECT COUNT(*) FROM ml_labels WHERE superseded_by IS NULL").fetchone()[0] == 1

    service.undo(db, done["action_id"])
    assert db.execute("SELECT COUNT(*) FROM known_places WHERE deleted_at IS NULL").fetchone()[0] == 0
    assert db.execute("SELECT COUNT(*) FROM ml_labels WHERE superseded_by IS NULL").fetchone()[0] == 0


def test_a_new_place_with_visits_is_not_removed_by_undo(db):
    regular_spot(db, 3000)
    daily(db)
    cards.raise_cards(db, NOW)
    done = act(db, items(db)[0]["id"], "rename", {"name": "Invented bakery"})
    db.execute("INSERT INTO place_visits (known_place_id, arrived_at) SELECT id, ? FROM known_places", (day(9),))
    db.commit()
    with pytest.raises(Conflict):
        service.undo(db, done["action_id"])


def test_a_spot_off_the_pin_becomes_a_sub_place_and_undone(db):
    add_place(db, 1, "Invented campus")
    regular_spot(db, 110, place=1)
    daily(db)
    cards.raise_cards(db, NOW)
    item = items(db)[0]
    assert json.loads(item["payload"])["type"] == "sub"
    done = act(db, item["id"], "name_spot", {"name": "kiosk"})
    live = "SELECT COUNT(*) FROM sub_places WHERE archived_at IS NULL"
    assert db.execute(live).fetchone()[0] == 1
    service.undo(db, done["action_id"])
    assert db.execute(live).fetchone()[0] == 0


@pytest.mark.parametrize("status", ["open", "dismissed"])
def test_a_spot_another_finder_asked_about_is_left_to_it(db, status):
    add_place(db, 1, "Invented campus")
    regular_spot(db, 110, place=1)
    item = queue.add("location", "new_spot", "x", "t", {"latitude": BASE[0] + 120 * M, "longitude": BASE[1]}, conn=db)
    db.execute("UPDATE review_queue SET status = ? WHERE id = ?", (status, item))
    db.commit()
    daily(db)
    assert cards.raise_cards(db, NOW)["raised"] == 0


def test_two_places_in_one_cluster_link_to_merge(db):
    add_place(db, 1, "Invented north", north=-40, radius=50)
    add_place(db, 2, "Invented south", north=40, radius=50)
    for d in range(8):
        add_stop(db, d, -5, place=1)
        add_stop(db, d, 5, place=2, hour=14)
    daily(db)
    cards.raise_cards(db, NOW)
    item = items(db)[0]
    assert json.loads(item["payload"])["type"] == "merge"
    assert json.loads(item["explanation"])["links"][0]["to"] == "/location/places?merge=1,2"


def test_thin_data_raises_nothing_and_a_dismissed_card_stays_dismissed(db):
    for d in range(4):                                     # fewer than five stops
        add_stop(db, d, 3000)
    daily(db)
    assert cards.raise_cards(db, NOW)["raised"] == 0

    for d in range(4, 8):
        add_stop(db, d, 3000)
    daily(db)
    cards.raise_cards(db, NOW)
    act(db, items(db)[0]["id"], "dismiss", {"reason": "not_a_place"})
    add_stop(db, 9, 3004)
    daily(db)
    assert cards.raise_cards(db, NOW)["raised"] == 0 and not items(db)


def test_a_card_that_no_longer_applies_is_closed(db):
    regular_spot(db, 3000)
    daily(db)
    cards.raise_cards(db, NOW)
    add_place(db, 1, "Invented bakery", north=3000)
    daily(db)
    assert cards.raise_cards(db, NOW)["closed"] == 1
