import json
import sqlite3
from datetime import date, datetime, timedelta, timezone

import pytest

from bank_fixtures import queue_tables
from database.review import digest, service
from database.review.unusual_spend_draft import build_facts, draft_open
from database.review.unusual_spend_scan import scan
from ml import spend_anomalies as sa

NOW = datetime(2026, 6, 1, tzinfo=timezone.utc)
START = date(2026, 1, 1)


def day(n):
    return (START + timedelta(days=n)).isoformat()


@pytest.fixture
def db():
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    queue_tables(c)
    c.executescript("""
        DROP TABLE IF EXISTS transactions;
        DROP TABLE IF EXISTS daily_summary;
        CREATE TABLE transactions (id TEXT, source TEXT, currency TEXT, amount REAL, amount_gbp REAL, timestamp TEXT,
            description TEXT, merchant TEXT, payee TEXT, category TEXT, state TEXT, is_internal INTEGER, is_interest INTEGER);
        CREATE TABLE daily_summary (date TEXT, country_code TEXT, utc_start TEXT, utc_end TEXT);
        CREATE TABLE ml_anomalies (id INTEGER PRIMARY KEY, detected_at TEXT, domain TEXT, anomaly_type TEXT, severity REAL,
            context_json TEXT, explained INTEGER DEFAULT 0);
        CREATE TABLE ml_runs (id INTEGER PRIMARY KEY, model TEXT, version TEXT, status TEXT, compute_host TEXT, started_at TEXT,
            finished_at TEXT, days_used INTEGER, features_used TEXT, params_json TEXT);
    """)
    for n in range(60):
        c.execute("INSERT INTO daily_summary VALUES (?, 'us', ?, ?)", (day(n), day(n) + "T00:00:00", day(n + 1) + "T00:00:00"))
        pay(c, n, 8 + n % 3, "Blue Teapot", "Food & Dining")
    c.commit()
    return c


def pay(c, n, gbp, name, category, state="COMPLETED", internal=0, tx=None):
    tx = tx or f"{name}-{n}-{gbp}-{state}"
    c.execute("INSERT INTO transactions VALUES (?, 'card', 'USD', ?, ?, ?, ?, NULL, NULL, ?, ?, ?, 0)",
              (tx, -gbp, -gbp, day(n) + "T12:00:00", name, category, state, internal))
    c.commit()
    return tx


def flags(c):
    spend, days = sa.load(c)
    return sa.detect(spend, days, NOW)


def test_ordinary_history_flags_nothing(db):
    assert flags(db) == []


def test_a_large_payment_is_flagged_once_and_not_again_as_a_day(db):
    pay(db, 45, 180, "Gilded Heron", "Food & Dining")
    found = flags(db)
    assert [(f["type"], f["day"], f["name"]) for f in found] == [("payment", day(45), "Gilded Heron")]
    assert found[0]["z"] >= sa.Z_FLAG and found[0]["n_category"] == 45


def test_a_payment_is_judged_only_on_earlier_days(db):
    pay(db, 3, 180, "Gilded Heron", "Food & Dining")          # too little history before it
    assert [f for f in flags(db) if f["type"] == "payment"] == []


@pytest.mark.parametrize("kw", [{"state": "REVERTED"}, {"state": "DECLINED"}, {"state": "PENDING"}, {"internal": 1}])
def test_money_that_did_not_move_or_stayed_yours_is_ignored(db, kw):
    pay(db, 45, 180, "Gilded Heron", "Food & Dining", **kw)
    assert flags(db) == []


def test_many_small_payments_make_an_unusual_day(db):
    for i in range(12):
        pay(db, 45, 15, f"Stall {i}", "Shopping")
    found = flags(db)
    assert [(f["type"], f["day"]) for f in found] == [("day", day(45))]
    assert len(found[0]["normal_days"]) == 3


def test_rent_and_bookings_do_not_make_a_day_unusual(db):
    pay(db, 45, 900, "Lantern Lodge", "Housing")
    assert flags(db) == []


def test_scan_raises_once_records_a_run_and_does_not_count_in_the_digest(db):
    pay(db, 45, 180, "Gilded Heron", "Food & Dining")
    first, second = scan(db, NOW), scan(db, NOW)
    assert (first["raised"], second["raised"], second["closed"]) == (1, 0, 0)
    row = db.execute("SELECT * FROM ml_anomalies").fetchall()
    assert len(row) == 1 and row[0]["detected_at"] == day(45) and json.loads(row[0]["context_json"])["run_id"] == first["run_id"]
    item = db.execute("SELECT * FROM review_queue").fetchone()
    ex = json.loads(item["explanation"])
    assert item["severity"] is None and "Gilded Heron" in ex["headline"]
    assert ex["evidence"]["table"]["rows"][0][3].endswith("(flagged)")
    assert digest.daily(db, 24 * 365, now=datetime.now(timezone.utc))["new"] == 0


def test_confirm_and_dismiss_are_labels_and_can_be_undone(db):
    pay(db, 45, 180, "Gilded Heron", "Food & Dining")
    scan(db, NOW)
    item = db.execute("SELECT id FROM review_queue").fetchone()["id"]
    done = service.perform(db, item, "confirm_unusual")
    assert done["item"]["status"] == "resolved"
    assert service.undo(db, done["action_id"])["item"]["status"] == "open"
    out = service.perform(db, item, "dismiss", {"reason": "normal_for_me"})
    assert out["item"]["status"] == "dismissed"
    assert scan(db, NOW)["raised"] == 0


def test_an_item_whose_payment_is_reversed_is_closed(db):
    tx = pay(db, 45, 180, "Gilded Heron", "Food & Dining")
    scan(db, NOW)
    db.execute("UPDATE transactions SET state = 'REVERTED' WHERE id = ?", (tx,))
    assert scan(db, NOW)["closed"] == 1
    assert db.execute("SELECT status, resolved_by FROM review_queue").fetchone()["resolved_by"] == "auto"


def evidence_tables(c):
    c.executescript("""
        CREATE TABLE spend_notes (noted_at TEXT, merchant TEXT, description TEXT, token_id TEXT, deleted_at TEXT);
        CREATE TABLE place_visits_cleaned (known_place_id INTEGER, arrived_at TEXT, departed_at TEXT, duration_mins INTEGER);
        CREATE TABLE known_places (id INTEGER, label TEXT);
        CREATE TABLE photos_visible (local_date TEXT, taken_at TEXT, description TEXT, description_occasion TEXT, comment TEXT);
        CREATE TABLE journal_visible (local_date TEXT, text TEXT);
        CREATE TABLE flights (departed_at TEXT, origin_city TEXT, destination_city TEXT);
        ALTER TABLE daily_summary ADD COLUMN city TEXT;
        ALTER TABLE daily_summary ADD COLUMN country TEXT;
    """)
    c.execute("INSERT INTO journal_visible VALUES (?, 'Booked the lantern walk for everyone, ref 123456789')", (day(46),))
    c.execute("INSERT INTO photos_visible VALUES (?, ?, 'A group holding lanterns', NULL, NULL)", (day(46), day(46)))


def card(db):
    pay(db, 45, 180, "Gilded Heron", "Food & Dining")
    evidence_tables(db)
    scan(db, NOW)


def answer(summary, facts=("J1", "F1", "J9")):
    return {"status": "ok", "insight": {"model": "m", "explanation": {"summary": summary, "reasons": [{"text": "t", "fact": f} for f in facts]}}}


def explanation(db):
    return json.loads(db.execute("SELECT explanation FROM review_queue").fetchone()["explanation"])


def test_the_facts_hold_the_days_records_and_mask_long_numbers(db):
    card(db)
    facts = build_facts(db, json.loads(db.execute("SELECT payload FROM review_queue").fetchone()["payload"]))
    assert facts["flag"]["amount_gbp"] == 180 and "[FLAGGED]" in facts["evidence"]["P1"]
    assert "lantern walk" in facts["evidence"]["J1"] and "123456789" not in facts["evidence"]["J1"]


def test_a_suggestion_is_stored_once_and_offered_as_the_note(db):
    card(db)
    sent = []
    post = lambda feature, subject, facts: sent.append((feature, subject)) or answer("Probably the group lantern walk.")
    assert draft_open(db, post, NOW)["drafted"] == 1
    assert draft_open(db, post, NOW)["asked"] == 0 and len(sent) == 1 and sent[0][0] == "anomaly"
    ex = explanation(db)
    assert ex["draft"] == {"text": "Probably the group lantern walk.", "basis": "1 photo, 1 journal entry"}
    assert ex["actions"][0]["defaults"] == {"note": "Probably the group lantern walk."}


def test_no_explanation_is_not_shown_or_asked_again(db):
    card(db)
    assert draft_open(db, lambda *a: answer("No explanation found", ()), NOW)["none_found"] == 1
    assert explanation(db)["draft"] is None and explanation(db)["actions"][0]["defaults"] == {}
    assert draft_open(db, lambda *a: answer("x"), NOW)["asked"] == 0


def test_a_recent_or_paused_card_waits_for_a_later_run(db):
    card(db)
    soon = datetime.combine(START + timedelta(days=48), datetime.min.time(), tzinfo=timezone.utc)
    assert draft_open(db, lambda *a: answer("x"), soon)["asked"] == 0
    assert draft_open(db, lambda *a: {"status": "paused", "reason": "cap"}, NOW)["paused"] == "cap"
    assert draft_open(db, lambda *a: answer("Later."), NOW)["drafted"] == 1


def test_a_rejected_answer_is_tried_three_times_only(db):
    card(db)
    for _ in range(3):
        assert draft_open(db, lambda *a: {"status": "unverified"}, NOW)["failed"] == 1
    assert draft_open(db, lambda *a: answer("x"), NOW)["asked"] == 0 and explanation(db)["draft"] is None


def visit(c, place, offset, start="18:00:00", end="20:00:00"):
    c.execute("INSERT INTO place_visits_cleaned VALUES (?, ?, ?, 120)", (place, f"{day(offset)}T{start}Z", f"{day(offset)}T{end}Z"))


def facts_of(db):
    return build_facts(db, json.loads(db.execute("SELECT payload FROM review_queue").fetchone()["payload"]))["evidence"]


def test_a_spend_note_says_where_it_was_typed(db):
    card(db)
    db.execute("INSERT INTO known_places VALUES (1, 'Copper Kettle')")
    visit(db, 1, 45)
    db.execute("INSERT INTO spend_notes (noted_at, merchant, description) VALUES (?, 'Gilded Heron', 'dinner')", (f"{day(45)}T19:05:00Z",))
    db.execute("INSERT INTO spend_notes (noted_at, merchant, description) VALUES (?, 'Gilded Heron', 'later')", (f"{day(45)}T23:00:00Z",))
    facts = facts_of(db)
    assert facts["N1"].endswith("typed while at Copper Kettle") and "typed while at" not in facts["N2"]


def test_places_say_how_familiar_they_were(db):
    card(db)
    db.executemany("INSERT INTO known_places VALUES (?, ?)", [(1, "Copper Kettle"), (2, "Lantern Hall"), (3, "Fern Gym")])
    for offset in (30, 31, 45):
        visit(db, 1, offset)
    visit(db, 2, 45)
    visit(db, 3, 40)
    visit(db, 3, 45)
    for offset in (20, 21):
        visit(db, 1, offset)
    lines = " | ".join(v for k, v in facts_of(db).items() if k.startswith("V"))
    assert "Copper Kettle, 120 minutes, a regular place, visited on 4 earlier days" in lines
    assert "Lantern Hall, 120 minutes, first recorded visit" in lines
    assert "Fern Gym, 120 minutes, visited on 1 earlier day" in lines
