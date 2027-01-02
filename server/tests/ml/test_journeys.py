"""L07: journeys (splitting, speed rules, flights, labels) and their review cards."""
import json
import random
import sqlite3
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pytest

from database.review import ml_journey_mode as cards
from database.review import service
from ml.features import journeys
from ml.features.common import iso
from fake_trip import track

T0 = datetime(2030, 3, 1, 9, 0, tzinfo=timezone.utc)
NOW = datetime(2030, 3, 3, 8, 0, tzinfo=timezone.utc)
HOME = (10.0, -150.0)


def fixes(*legs, start=T0):
    return [{"t": datetime.fromisoformat(f["timestamp"].replace("Z", "+00:00")).timestamp(), "latitude": f["lat"],
             "longitude": f["lon"], "speed": f["speed"], "altitude": f["altitude"], "motion": f["motion"]}
            for f in track(start, HOME, legs)]


# ── splitting ────────────────────────────────────────────────────────────────

def test_a_stop_over_three_minutes_splits_and_a_short_one_does_not():
    walk = ("move", 5, 10, '["walking"]')
    assert len(journeys.split(fixes(("still", 5), walk, ("still", 2), walk, ("still", 5)))) == 1
    parts = journeys.split(fixes(("still", 5), walk, ("still", 6), walk, ("still", 5)))
    assert len(parts) == 2
    assert all(9 * 60 <= p[-1]["t"] - p[0]["t"] <= 11 * 60 for p in parts)


def test_a_silence_over_ten_minutes_splits_and_a_shorter_one_that_covered_ground_does_not():
    walk = ("move", 5, 10, '["walking"]')
    assert len(journeys.split(fixes(walk, ("silent", 8, 30), walk))) == 1
    assert len(journeys.split(fixes(walk, ("silent", 12, 30), walk))) == 2
    assert len(journeys.split(fixes(walk, ("silent", 8, 0), walk))) == 2      # silent and nowhere: it was a stop


def test_jitter_is_not_a_journey_but_a_round_trip_is():
    assert [j for j in journeys.split(fixes(("still", 60))) if journeys.worth_keeping(j)] == []
    short = journeys.split(fixes(("still", 5), ("move", 5, 2, None), ("still", 5)))
    assert not any(journeys.worth_keeping(j) for j in short)                # under 300 m
    loop = fixes(("move", 5, 5, None), ("move", -5, 5, None))
    assert journeys.worth_keeping(journeys.split(loop)[0])


@pytest.mark.parametrize("kph, motion, mode", [(5, '["walking"]', "walk"), (11, None, "run"), (22, None, "cycle"),
                                               (60, '["driving"]', "road"), (400, None, "unknown"),
                                               (6, '["driving"]', "unknown")])
def test_speed_rules(kph, motion, mode):
    found = journeys.features(journeys.split(fixes(("move", kph, 10, motion)))[0])
    assert journeys.rule_mode(found, journeys.limits()) == mode


def test_features():
    found = journeys.features(journeys.split(fixes(("move", 12, 10, '["running"]')))[0])
    assert found["mean_kph"] == pytest.approx(12, rel=0.05)
    assert found["straightness"] == pytest.approx(1, rel=0.01)
    assert found["motion"] == {"running": 1.0}
    assert found["stop_share"] == 0


# ── the database ─────────────────────────────────────────────────────────────

@pytest.fixture
def db(tmp_path):
    from database.flights.table import table as flights
    from database.location.known_places.table import table as places
    from database.location.noise.table import table as noise
    from database.location.overland.table import table as overland
    from database.ml.location_segments import table as segments
    from database.ml.model_store import table as store
    from database.periods.table import table as periods
    from database.places.table import table as geo
    from database.review.actions import table as actions
    from database.review.queue import table as queue
    from database.transaction.table import table as money
    from database.transition.country.table import table as countries
    from database.transition.timezone.table import table as zones
    path = tmp_path / "t.db"
    with patch("database.connection.DB_FILE", path):
        for t in (geo, overland, places, noise, periods, flights, countries, zones, segments, store, queue, actions,
                  money):
            t.init()
        noise.init_clean_view()
        conn = sqlite3.connect(path)
        conn.row_factory = sqlite3.Row
        conn.execute("INSERT INTO transition_timezone (transitioned_at, from_tz, to_tz, from_offset, to_offset) "
                     "VALUES ('2029-12-01T00:00:00Z', 'UTC', 'UTC', '+00:00', '+00:00')")
        conn.commit()
        yield conn
        conn.close()


def put(conn, *legs, start=T0, at=HOME):
    conn.executemany("INSERT INTO location_overland (device_id, timestamp, latitude, longitude, speed, altitude, motion) "
                     "VALUES ('invented', :timestamp, :lat, :lon, :speed, :altitude, :motion)", track(start, at, legs))
    conn.commit()


def build(conn, **kw):
    return journeys.rebuild(conn, now=NOW, **kw)


def rows(conn):
    return [dict(r) for r in conn.execute("SELECT * FROM ml_location_segments ORDER BY start_ts")]


def items(conn):
    return [dict(r) for r in conn.execute("SELECT * FROM review_queue ORDER BY id")]


WALK = ("move", 5, 12, '["walking"]')
DRIVE = ("move", 50, 15, '["driving"]')


def test_rebuild_is_idempotent(db):
    put(db, ("still", 5), WALK, ("still", 30), DRIVE, ("still", 5))
    assert build(db)["journeys"] == 2
    before = [(r["start_ts"], r["end_ts"], r["mode"]) for r in rows(db)]
    build(db)
    assert [(r["start_ts"], r["end_ts"], r["mode"]) for r in rows(db)] == before
    assert [m for _, _, m in before] == ["walk", "road"]


def test_a_journey_across_midnight_belongs_to_the_day_it_began(db):
    put(db, ("still", 5), DRIVE, ("still", 5), start=datetime(2030, 3, 1, 23, 50, tzinfo=timezone.utc))
    build(db)
    build(db, from_date="2030-03-02")
    assert len(rows(db)) == 1 and rows(db)[0]["start_ts"].startswith("2030-03-01T23:5")


def fly(conn, departed, arrived, km, source="manual"):
    conn.execute("INSERT INTO flights (origin_iata, destination_iata, departed_at, arrived_at, distance_km, source) "
                 "VALUES ('AAA', 'BBB', ?, ?, ?, ?)", (iso(departed.timestamp()), iso(arrived.timestamp()), km, source))
    conn.commit()


def test_a_flight_is_counted_once(db):
    takeoff = T0 + timedelta(minutes=30)
    put(db, DRIVE, ("still", 10))
    put(db, ("move", 600, 60, None), start=takeoff, at=(10.2, -150.0))
    put(db, ("still", 5), DRIVE, ("still", 5), start=takeoff + timedelta(minutes=80), at=(15.6, -150.0))
    fly(db, takeoff, takeoff + timedelta(minutes=60), 600)
    fly(db, takeoff + timedelta(minutes=2), takeoff + timedelta(minutes=58), 600, "detected")
    build(db)
    assert [r["mode"] for r in rows(db)] == ["road", "flight", "road"]
    assert rows(db)[1]["distance_m"] == 600_000


def test_a_flight_the_track_disproves_is_ignored(db):
    put(db, ("still", 5), DRIVE, ("still", 120), DRIVE, ("still", 5))
    fly(db, T0 + timedelta(minutes=2), T0 + timedelta(minutes=100), 3000)
    build(db)
    assert [r["mode"] for r in rows(db)] == ["road", "road"]


# ── labels and cards ─────────────────────────────────────────────────────────

def test_a_card_is_answered_and_the_label_survives_a_different_split(db):
    put(db, ("still", 5), DRIVE, ("still", 10))
    build(db)
    assert cards.raise_cards(db, NOW) == 1
    assert cards.raise_cards(db, NOW) == 0
    item = items(db)[0]
    ex = json.loads(item["explanation"])
    assert ex["map"]["track"] and ex["suggestion"]["action"] is None
    done = service.perform(db, item["id"], "mode_bus")
    assert (rows(db)[0]["mode"], rows(db)[0]["source"]) == ("bus", "label")

    db.execute("DELETE FROM location_overland WHERE timestamp < ?", (iso((T0 + timedelta(minutes=8)).timestamp()),))
    db.commit()
    build(db)                                   # it now starts later, and overlaps the label by more than half
    assert (rows(db)[0]["mode"], rows(db)[0]["source"]) == ("bus", "label")
    assert cards.raise_cards(db, NOW) == 0

    service.undo(db, done["action_id"])
    assert (rows(db)[0]["mode"], rows(db)[0]["source"]) == ("road", "rule")


def test_more_than_one_keeps_which_ones(db):
    one_card(db)
    item = items(db)[0]
    mixed = next(a for a in json.loads(item["explanation"])["actions"] if a["id"] == "mode_mixed")
    assert mixed["needs"] == ["modes"] and ["train", "Train, tram or tube"] in mixed["options"]
    for bad in ({}, {"modes": ["train"]}, {"modes": ["train", "mixed"]}, {"modes": "train"}):
        with pytest.raises(ValueError):
            service.perform(db, item["id"], "mode_mixed", bad)
    done = service.perform(db, item["id"], "mode_mixed", {"modes": ["train", "walk"]})
    assert done["item"]["resolution"] == "More than one: Walk + Train, tram or tube"
    assert json.loads(db.execute("SELECT detail_json FROM ml_labels").fetchone()[0])["modes"] == ["walk", "train"]
    assert rows(db)[0]["mode"] == "mixed"


def test_a_label_does_not_follow_a_much_longer_journey(db):
    a, b = "2030-03-01T09:00:00Z", "2030-03-01T09:10:00Z"
    assert journeys.same_journey(a, b, a, "2030-03-01T09:19:00Z")
    assert not journeys.same_journey(a, b, a, "2030-03-01T09:40:00Z")


def pay(conn, sub_category, when=T0):
    conn.execute("INSERT INTO transactions (id, source, bank, timestamp, amount, currency, merchant, category, "
                 "sub_category, state, raw) VALUES (?, 'invented', 'invented', ?, -5, 'GBP', 'Invented Rides', "
                 "'Transportation', ?, 'COMPLETED', '{}')", (f"{sub_category}{when}", iso(when.timestamp()), sub_category))
    conn.commit()


def one_card(conn):
    put(conn, ("still", 5), DRIVE, ("still", 10))
    build(conn)
    cards.raise_cards(conn, NOW)
    return json.loads(items(conn)[0]["explanation"])


def test_a_ride_share_that_day_preselects_car_whatever_the_time(db):
    pay(db, "Ride-share", T0 + timedelta(hours=10))
    assert one_card(db)["suggestion"]["action"] == "mode_car"


def test_public_transport_highlights_without_choosing(db):
    pay(db, "Public Transport")
    ex = one_card(db)
    assert ex["suggestion"]["action"] is None
    assert [a["id"] for a in ex["actions"] if a.get("highlight")] == ["mode_bus", "mode_train"]


def test_a_payment_the_day_before_says_nothing(db):
    pay(db, "Ride-share", T0 - timedelta(days=1))
    assert one_card(db)["suggestion"]["action"] is None


def test_first_batch_then_the_weekly_cap(db):
    for i in range(30):
        put(db, ("still", 5), WALK, ("still", 5), start=T0 - timedelta(days=i % 20, hours=i // 20 * 3))
    build(db)
    assert cards.raise_cards(db, NOW) == cards.FIRST_BATCH
    later = datetime.now(timezone.utc) + timedelta(days=8)          # cards are stamped with the real clock
    with patch.object(cards, "WEEKLY_DAYS", (later - T0).days + 40 if later > T0 else 40):
        assert cards.raise_cards(db, later) == 5
        assert cards.raise_cards(db, datetime.now(timezone.utc)) == 0


def test_a_cap_of_zero_raises_nothing(db):
    put(db, ("still", 5), WALK, ("still", 10))
    build(db)
    with patch.object(cards, "get_value", lambda name, default=None: 0):
        assert cards.raise_cards(db, NOW) == 0


def test_choose_prefers_unsure_and_unlike_journeys():
    def seg(mode, metres, speed, i):
        return {"mode": mode, "distance_m": metres, "duration_mins": 10, "start_ts": str(i),
                "features_json": json.dumps({"p90_kph": speed})}
    pool = [seg("walk", 800, 5, 1), seg("walk", 820, 5, 2), seg("road", 9000, 60, 3), seg("unknown", 2000, 20, 4)]
    assert sorted(s["start_ts"] for s in cards.choose(pool, [seg("walk", 800, 5, 0)], 2)) == ["3", "4"]


def test_a_label_goes_to_the_journey_it_shares_most_with():
    """The narrowing to journeys that can overlap gives the same answer as comparing with every one."""
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE ml_location_segments (id INTEGER PRIMARY KEY, start_ts TEXT, end_ts TEXT, mode TEXT, "
                 "source TEXT, features_json TEXT)")
    conn.execute("CREATE TABLE ml_labels (id INTEGER PRIMARY KEY, kind TEXT, start_ts TEXT, end_ts TEXT, value TEXT, "
                 "superseded_by INTEGER)")
    rng = random.Random(1)

    def span():
        start = 1_800_000_000 + rng.randrange(0, 200_000)
        return iso(start), iso(start + rng.choice((0, 60, 600, 3600, 40_000)))

    spans = [span() for _ in range(200)]
    for a, b in spans:
        conn.execute("INSERT INTO ml_location_segments (start_ts, end_ts, mode, source) VALUES (?, ?, \x27walk\x27, \x27rule\x27)", (a, b))
    labels = rng.sample(spans, 40) + [span() for _ in range(100)]
    want = {}
    for n, (a, b) in enumerate(labels):
        conn.execute("INSERT INTO ml_labels (kind, start_ts, end_ts, value) VALUES (?, ?, ?, ?)", (journeys.KIND, a, b, f"v{n}"))
        shared, best = max((journeys.same_journey(a, b, c, d), i) for i, (c, d) in enumerate(spans, 1))
        if shared:
            want[best] = f"v{n}"
    assert journeys.apply_labels(conn) == len(want) > 40
    assert dict(conn.execute("SELECT id, mode FROM ml_location_segments WHERE source = \x27label\x27")) == want
