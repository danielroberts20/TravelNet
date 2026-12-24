import json
import sqlite3
from datetime import date, datetime, timedelta, timezone

import pytest

from bank_fixtures import queue_tables
from database.review import digest, service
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
