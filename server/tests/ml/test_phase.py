"""The trip phase rule, its review cards and the phase baselines, on invented days only."""
import json
import sqlite3
from datetime import date, datetime, timedelta, timezone
from unittest.mock import patch

import pandas as pd
import pytest

from database.review import ml_phase_change as cards
from database.review import ml_stretch_purpose as purpose_cards
from database.review import service
from ml import baselines
from ml.features import phase

A, B = (10.0, -150.0), (12.0, -148.0)
NOW = datetime(2030, 3, 1, tzinfo=timezone.utc)


def day(n: int) -> str:
    return (date(2030, 1, 1) + timedelta(days=n)).isoformat()


def rows(bases, transit=()):
    return [{"date": day(i), "base_lat": b and b[0], "base_lon": b and b[1], "was_in_transit": int(i in transit)}
            for i, b in enumerate(bases)]


def spans(found):
    return [(s["first"], s["last"], s["open"]) for s in found]


def test_nine_of_fourteen_nights_with_one_away_is_settled():
    r = rows([A] * 5 + [B] + [A] * 4)
    assert phase.phase_as_of(r)[-1] == "settled"
    assert spans(phase.stretches(r)) == [(0, 9, True)]
    assert phase.stretches(r)[0]["away_nights"] == 1


def test_eight_of_fourteen_nights_is_moving():
    r = rows([A] * 4 + [B] * 6 + [A] * 4)
    assert set(phase.phase_as_of(r)) == {"moving"}
    assert phase.stretches(r) == []


def test_the_stretch_looks_back_but_the_as_of_reading_does_not():
    r = rows([A] * 12)
    assert phase.phase_as_of(r)[:9] == ["moving"] * 8 + ["settled"]
    assert phase.day_phases(r, phase.stretches(r)) == ["settled"] * 12


def test_a_night_away_stays_inside_an_open_stretch_and_leaving_ends_it():
    assert spans(phase.stretches(rows([A] * 12 + [B]))) == [(0, 12, True)]
    assert spans(phase.stretches(rows([A] * 12 + [B] * 6))) == [(0, 11, False)]
    assert spans(phase.stretches(rows([A] * 12 + [B] * 9))) == [(0, 11, False), (12, 20, True)]


def test_a_flight_day_is_transit_ends_the_stretch_and_restarts_the_count():
    r = rows([A] * 10 + [A] + [A] * 8, transit={10})
    assert phase.day_phases(r, phase.stretches(r))[8:13] == ["settled", "settled", "transit", "moving", "moving"]
    assert spans(phase.stretches(r)) == [(0, 9, False)]
    assert phase.phase_as_of(r)[-1] == "moving"


# ── the database: writing, cards and answers ─────────────────────────────────

@pytest.fixture
def db(tmp_path):
    from database.flights.table import table as flights
    from database.location.known_places.table import table as places
    from database.ml.features import table as features
    from database.ml.model_store import table as store
    from database.ml.table import table as ml
    from database.periods.table import table as periods
    from database.places.table import table as geo
    from database.transaction.table import table as transactions
    from database.review.actions import table as actions
    from database.review.queue import table as queue
    from database.transition.country.table import table as countries
    from database.transition.timezone.table import table as zones
    path = tmp_path / "t.db"
    with patch("database.connection.DB_FILE", path):
        for t in (geo, places, transactions, periods, flights, countries, zones, features, ml, store, queue, actions):
            t.init()
        conn = sqlite3.connect(path)
        conn.row_factory = sqlite3.Row
        conn.execute("INSERT INTO transition_timezone (transitioned_at, from_tz, to_tz, from_offset, to_offset) "
                     "VALUES ('2029-12-01T00:00:00Z', 'UTC', 'UTC', '+00:00', '+00:00')")
        conn.commit()
        yield conn
        conn.close()


def put(conn, bases, start=0, transit=()):
    for i, (lat, lon) in enumerate(bases, start):
        conn.execute("INSERT OR REPLACE INTO ml_day_facts (date, base_lat, base_lon, base_carried, was_in_transit, "
                     "country_code, hours_base, hours_known, hours_other, places_visited, first_time_places, "
                     "coverage_pct, feature_version) VALUES (?, ?, ?, 0, ?, 'xx', 0, 0, 0, 0, 0, 0, 2)",
                     (day(i), lat, lon, int(i in transit)))
    conn.commit()


def items(conn):
    return [dict(r) for r in conn.execute("SELECT * FROM review_queue ORDER BY id")]


def phases(conn):
    return [r[0] for r in conn.execute("SELECT phase FROM ml_day_facts ORDER BY date")]


def segments(conn):
    return [dict(r) for r in conn.execute("SELECT * FROM ml_segments ORDER BY start_ts")]


def run(conn, now=NOW):
    phase.write(conn)
    conn.commit()
    return cards.raise_cards(conn, now)


def test_write_marks_days_and_stores_each_run(db):
    put(db, [B] * 2 + [A] * 10)
    run(db)
    assert phases(db) == ["moving"] * 2 + ["settled"] * 10
    assert [(s["label"], s["start_ts"][:10], s["end_ts"][:10]) for s in segments(db)] == [
        ("moving", day(0), day(2)), ("settled", day(2), day(12))]
    assert phase.write(db)["changed"] == 0


def test_a_card_is_raised_once_when_a_late_upload_moves_the_start(db):
    put(db, [B] * 3 + [A] * 9)
    assert run(db) == 2                        # the settled stretch, then the three days before it
    put(db, [A] * 3)
    assert run(db) == 0
    assert len(items(db)) == 2
    assert json.loads(items(db)[0]["payload"])["first"] == day(0)
    assert json.loads(items(db)[0]["explanation"])["suggestion"]["action"] == "confirm"


def test_rename_confirms_and_undo_withdraws_it(db):
    put(db, [A] * 10)
    run(db)
    out = service.perform(db, items(db)[0]["id"], "rename", {"name": "Invented farm"})
    seg = segments(db)[0]
    assert seg["confirmed_at"] and json.loads(seg["detail_json"])["name"] == "Invented farm"
    assert out["item"]["status"] == "resolved"
    run(db)
    assert len(items(db)) == 1
    service.undo(db, out["action_id"])
    seg = segments(db)[0]
    assert seg["confirmed_at"] is None and json.loads(seg["detail_json"])["name"] is None


def test_not_a_change_turns_the_days_to_moving_and_is_not_asked_again(db):
    put(db, [A] * 10)
    run(db)
    out = service.perform(db, items(db)[0]["id"], "not_a_change")
    assert phases(db) == ["moving"] * 10
    put(db, [A] * 3, start=10)
    assert run(db) == 0
    assert phases(db) == ["moving"] * 13
    service.undo(db, out["action_id"])
    assert phases(db) == ["settled"] * 13


def test_not_a_change_leaves_the_next_place_alone(db):
    put(db, [A] * 12 + [B])                        # the night at B is still inside the open stretch at A
    run(db)
    service.perform(db, items(db)[0]["id"], "not_a_change")
    put(db, [B] * 8, start=13)
    assert run(db) == 1
    assert phases(db) == ["moving"] * 12 + ["settled"] * 9
    assert [i["status"] for i in items(db)] == ["resolved", "open"]


def test_the_weekly_cap(db):
    put(db, [A] * 10 + [B] * 10)
    with patch.object(cards, "get_value", return_value=1):
        assert run(db, None) == 1            # cards are dated by the real clock
        assert run(db, None) == 0
        assert run(db, datetime.now(timezone.utc) + timedelta(days=8)) == 1


def test_the_summary_reads_the_phase_only_when_live(db):
    from database.summary.table import table as summary
    from scheduled_tasks.daily_summary import location
    summary.init()
    put(db, [A] * 10)
    phase.write(db)
    db.execute("INSERT INTO daily_summary (date) VALUES (?)", (day(0),))
    with patch.object(location, "get_value", return_value="shadow"):
        assert location._travel_phase(db, {"date": day(0)}) == {"travel_phase": None}
        assert location.sync_travel_phase(db) == 0
    with patch.object(location, "get_value", return_value="live"):
        assert location._travel_phase(db, {"date": day(0)}) == {"travel_phase": "settled"}
        assert location.sync_travel_phase(db) == 1
        assert location.sync_travel_phase(db) == 0


# ── moving stretches ──

C, D, E = (14.0, -146.0), (16.0, -144.0), (18.0, -142.0)
ROAD = [B, C, D, E, B]


def test_a_finished_moving_stretch_raises_its_own_card_but_a_short_or_latest_one_does_not(db):
    put(db, [C] * 2 + [B] + [A] * 12)             # three days, then settled
    assert run(db) == 2
    assert [json.loads(i["payload"]).get("phase") for i in items(db)] == [None, "moving"]
    assert items(db)[1]["ref_key"] == f"moving:{day(0)}"
    assert run(db) == 0
    put(db, ROAD, start=15, transit={15})          # still the latest run
    run(db)
    assert len(items(db)) == 2


def test_confirming_a_moving_stretch_marks_it(db):
    put(db, ROAD + [A] * 12)
    run(db)
    out = service.perform(db, items(db)[1]["id"], "rename", {"name": "Invented road trip"})
    seg = segments(db)[0]
    assert seg["label"] == "moving" and seg["confirmed_at"]
    assert json.loads(seg["detail_json"])["name"] == "Invented road trip"
    assert segments(db)[1]["confirmed_at"] is None            # the settled stretch was not answered
    assert run(db) == 0
    service.undo(db, out["action_id"])
    assert segments(db)[0]["confirmed_at"] is None


def test_saying_settled_turns_the_moving_days_and_raises_no_new_card(db):
    put(db, ROAD + [A] * 12)
    run(db)
    with pytest.raises(Exception):
        service.perform(db, items(db)[1]["id"], "not_a_change")
    out = service.perform(db, items(db)[1]["id"], "was_settled")
    assert phases(db) == ["settled"] * 17
    assert segments(db)[0]["confirmed_at"] and json.loads(segments(db)[0]["detail_json"])["said_settled"]
    assert run(db) == 0
    service.undo(db, out["action_id"])
    assert phases(db) == ["moving"] * 5 + ["settled"] * 12


def test_the_cap_can_be_raised_for_a_backlog(db):
    put(db, ROAD + [A] * 10)
    with patch.object(cards, "get_value", return_value=1):
        assert run(db, None) == 1
        assert cards.raise_cards(db, cap=10) == 1


# ── phase baselines ──────────────────────────────────────────────────────────

def test_a_thin_phase_baseline_is_blended_into_country_and_kind():
    got = baselines.blend_baseline((100.0, 10.0, 21), (50.0, 5.0, 90), (200.0, 20.0, 7))
    assert got.source == "blend" and got.n == 7 and got.median == pytest.approx(100 + (200 - 100) / 3)
    assert baselines.blend_baseline((100.0, 10.0, 21), None, (200.0, 20.0, 21)).median == 200.0
    assert baselines.blend_baseline(None, None, (200.0, 20.0, 5)).source == "phase"


def test_phase_baselines_leave_transit_out():
    index = pd.date_range("2030-01-01", periods=20)
    values = pd.DataFrame({"steps": range(20)}, index=index, dtype=float)
    country = pd.Series(["xx"] * 20, index=index, dtype=object)
    phase_of = pd.Series(["settled"] * 8 + ["moving"] * 6 + ["transit"] * 6, index=index, dtype=object)
    got = {(r[0], r[1]): r[6] for r in baselines.compute_baselines(values, country, country, phase=phase_of)}
    assert got[("phase", "xx|settled")] == 8 and got[("phase", "xx|moving")] == 6
    assert ("phase", "xx|transit") not in got


def test_an_older_baselines_table_is_recreated_and_keeps_its_rows():
    from database.ml.correlations import _init_baselines
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE ml_baselines (scope TEXT NOT NULL CHECK (scope IN ('kind', 'country')), scope_key TEXT "
                 "NOT NULL, feature TEXT NOT NULL, window_days INTEGER NOT NULL, median REAL, spread REAL, n INTEGER "
                 "NOT NULL, first_date TEXT, last_date TEXT, computed_at TEXT NOT NULL, PRIMARY KEY (scope, scope_key, feature))")
    conn.execute("INSERT INTO ml_baselines VALUES ('country', 'xx', 'steps', 90, 1, 1, 5, NULL, NULL, 'now')")
    _init_baselines(conn)
    _init_baselines(conn)
    conn.execute("INSERT INTO ml_baselines VALUES ('phase', 'xx|settled', 'steps', 90, 1, 1, 5, NULL, NULL, 'now')")
    assert conn.execute("SELECT COUNT(*) FROM ml_baselines").fetchone()[0] == 2


# ── working or exploring (L22) ───────────────────────────────────────────────

def pay(conn, n: int, sub="Salary", state="COMPLETED"):
    conn.execute("INSERT INTO transactions (id, source, bank, timestamp, amount, currency, category, sub_category, state, "
                 "raw) VALUES (?, 's', 'b', ?, 100, 'GBP', 'Income', ?, ?, '')",
                 (f"{n}{sub}{state}", f"{day(n)}T09:00:00Z", sub, state))
    conn.commit()


def hours(conn, n: int, place: int, count: int, start=10):
    for h in range(start, start + count):
        conn.execute("INSERT INTO ml_hour_facts (hour_utc, local_date, local_hour, tz, state, known_place_id, coverage, "
                     "feature_version) VALUES (?, ?, ?, 'UTC', 'known', ?, 1, 2)",
                     (f"{day(n)}T{h:02d}:00:00Z", day(n), h, place))
    conn.commit()


def purposes(conn):
    return [json.loads(s["detail_json"]).get("purpose") for s in segments(conn) if s["label"] == "settled"]


def stretch(conn, now=NOW):
    phase.write(conn)
    conn.commit()
    return purpose_cards.raise_cards(conn, now)


def test_pay_without_regular_hours_is_working(db):
    put(db, [A] * 20)
    pay(db, 10)
    stretch(db)
    assert purposes(db) == ["working"]


def test_regular_weekdays_elsewhere_without_pay_are_working(db):
    put(db, [A] * 20)
    for n in (6, 7, 8):                    # 2030-01-07 is a Monday
        hours(db, n, 5, 4)
    stretch(db)
    assert purposes(db) == ["working"]
    assert json.loads(segments(db)[-1]["detail_json"])["work_days"] == 3


@pytest.mark.parametrize("days, long", [((6, 7, 8), 3), ((6, 7, 15), 4), ((11, 12, 13), 4)])
def test_short_days_spread_out_days_and_weekends_are_exploring(db, days, long):
    put(db, [A] * 20)
    for n in days:
        hours(db, n, 5, long)
    pay(db, 10, sub="Refund")
    pay(db, 11, state="REVERTED")
    stretch(db)
    assert purposes(db) == ["exploring"]


def test_one_card_and_the_answer_wins_until_undone(db):
    put(db, [A] * 20)
    assert stretch(db) == 1
    put(db, [A] * 2, start=20)
    assert stretch(db) == 0
    item = service._load(db, items(db)[0]["id"])
    assert purpose_cards.explain(db, item)["suggestion"]["action"] == "exploring"
    done = purpose_cards.apply(db, item, "working", {}, {})
    assert done["close"] == ("resolved", "working") and purposes(db) == ["working"]
    purpose_cards.undo(db, item, {"after": {"ledger": done["ledger"]}})
    assert purposes(db) == ["exploring"]


def test_a_new_stretch_is_not_asked_about_yet(db):
    put(db, [A] * 12)
    assert stretch(db) == 0
