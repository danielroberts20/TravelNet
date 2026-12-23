"""
Review kind ``category_check`` (finance): the explanation, confirm and set actions with undo, and the sample scan that
tops the check up. Uses the shared ``db`` fixture (full schema) like the old category review tests.
"""

import random
from unittest.mock import patch

import pytest

from database.review import actions as actions_module, category_scan, queue as queue_module, service
from database.review.queue import table as queue


@pytest.fixture
def q(db):
    db.execute(queue_module._DDL)
    for name, decl in queue_module._ADDED_COLUMNS:
        try:
            db.execute(f"ALTER TABLE review_queue ADD COLUMN {name} {decl}")
        except Exception:
            pass
    db.execute(actions_module._DDL)
    from database.transaction.feedback import CategoryFeedbackTable
    with patch("database.transaction.feedback.get_conn", side_effect=lambda read_only=False: db):
        CategoryFeedbackTable().init()
    db.commit()
    return db


def add_tx(db, tx_id, merchant="Woolworths", cat="Groceries", sub="Supermarket", conf=0.95, amount=-12.0, internal=0):
    db.execute(
        "INSERT INTO transactions (id, source, bank, timestamp, amount, currency, description, merchant, category, sub_category, "
        "confidence, state, is_internal, raw) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (tx_id, "wise_aud", "Wise", "2026-07-01T00:00:00Z", amount, "AUD", "Card payment", merchant, cat, sub, conf, None, internal, "{}"))
    db.commit()


def raise_item(db, tx_id):
    out = category_scan.raise_sample(db, limit=25, rng=random.Random(1))
    assert out["raised"] >= 1
    return db.execute("SELECT id FROM review_queue WHERE ref_key = ?", (f"wise_aud|AUD|{tx_id}",)).fetchone()[0]


def last_action(db):
    return db.execute("SELECT id FROM review_actions ORDER BY id DESC LIMIT 1").fetchone()[0]


def cats(db, tx_id):
    r = db.execute("SELECT category, sub_category, confidence FROM transactions WHERE id = ?", (tx_id,)).fetchone()
    return tuple(r)


def feedback(db, tx_id):
    return db.execute("SELECT category, sub_category, verdict, original_category FROM category_feedback WHERE id = ?", (tx_id,)).fetchone()


def test_a_confident_guess_suggests_confirming_and_confirming_undoes_cleanly(q):
    add_tx(q, "a1")
    item = raise_item(q, "a1")
    ex = service.annotate(q, item)
    assert ex["suggestion"]["action"] == "confirm_category" and ex["suggestion"]["code"] == "model_sure"
    assert ex["group_key"] is None and ex["severity"] is None
    assert ["confirm_category", "set_category", "dismiss", "snooze", "ask_later"] == [a["id"] for a in ex["actions"]]
    service.perform(q, item, "confirm_category", {})
    assert cats(q, "a1") == ("Groceries", "Supermarket", 1.0) and tuple(feedback(q, "a1")) == ("Groceries", "Supermarket", "confirmed", "Groceries")
    assert q.execute("SELECT status FROM review_queue WHERE id = ?", (item,)).fetchone()[0] == "resolved"
    service.undo(q, last_action(q))
    assert cats(q, "a1") == ("Groceries", "Supermarket", 0.95) and feedback(q, "a1") is None


def test_setting_another_category_corrects_it_and_undo_restores_the_models_guess(q):
    add_tx(q, "b1", cat="Miscellaneous", sub="Other", conf=0.4)
    item = raise_item(q, "b1")
    ex = service.annotate(q, item)
    assert ex["suggestion"]["action"] == "ask_later" and ex["cause"]["code"] == "unsure"
    with pytest.raises(ValueError):
        service.perform(q, item, "set_category", {"category": "Groceries", "sub_category": "Fuel"})
    service.perform(q, item, "set_category", {"category": "Groceries", "sub_category": "Supermarket"})
    assert cats(q, "b1") == ("Groceries", "Supermarket", 1.0) and tuple(feedback(q, "b1")) == ("Groceries", "Supermarket", "corrected", "Miscellaneous")
    service.undo(q, last_action(q))
    assert cats(q, "b1") == ("Miscellaneous", "Other", 0.4) and feedback(q, "b1") is None
    assert q.execute("SELECT status FROM review_queue WHERE id = ?", (item,)).fetchone()[0] == "open"


def test_what_you_decided_for_look_alikes_is_suggested_when_it_differs(q):
    for i in range(3):                                        # three earlier decisions, all Transport
        add_tx(q, f"h{i}", merchant="Uber", cat="Transportation", sub="Ride-share", conf=0.99)
        q.execute("INSERT INTO category_feedback VALUES (?,?,?,?,?,?,?,?,?,?)",
                  (f"h{i}", "wise_aud", "AUD", "Transportation", "Ride-share", "Transportation", "Ride-share", 0.99, "confirmed", "2026-07-02T00:00:00Z"))
    add_tx(q, "u1", merchant="Uber", cat="Groceries", sub="Supermarket", conf=0.99)
    q.commit()
    item = raise_item(q, "u1")
    ex = service.annotate(q, item)
    assert ex["cause"]["code"] == "lookalike_differs"
    assert ex["suggestion"] == {**ex["suggestion"], "action": "set_category", "confidence": "high",
                                "params": {"category": "Transportation", "sub_category": "Ride-share"}}


def test_changed_since_blocks_the_undo(q):
    add_tx(q, "c1")
    item = raise_item(q, "c1")
    service.perform(q, item, "confirm_category", {})
    q.execute("UPDATE transactions SET sub_category = 'Takeaway' WHERE id = 'c1'")
    q.commit()
    with pytest.raises(Exception) as e:
        service.undo(q, last_action(q))
    assert "changed since" in str(e.value)


def test_the_scan_tops_up_skips_reviewed_internal_and_queued_rows_and_closes_stale_items(q):
    for i in range(6):
        add_tx(q, f"s{i}")
    add_tx(q, "internal", internal=1)
    add_tx(q, "reviewed")
    q.execute("INSERT INTO category_feedback VALUES ('reviewed','wise_aud','AUD','Groceries','Supermarket','Groceries','Supermarket',0.9,'confirmed','2026-07-02T00:00:00Z')")
    q.commit()
    out = category_scan.raise_sample(q, limit=4, rng=random.Random(2))
    assert out["raised"] == 4 and out["open"] == 4
    keys = {r[0] for r in q.execute("SELECT ref_key FROM review_queue")}
    assert "wise_aud|AUD|internal" not in keys and "wise_aud|AUD|reviewed" not in keys
    assert category_scan.raise_sample(q, limit=4)["raised"] == 0                        # already at the limit
    assert q.execute("SELECT COUNT(*) FROM review_queue WHERE explanation IS NOT NULL").fetchone()[0] == 4   # explained as raised
    some = q.execute("SELECT ref_key FROM review_queue LIMIT 1").fetchone()[0]
    tid = some.split("|")[2]                                                            # reviewed on the old page instead
    q.execute("INSERT INTO category_feedback VALUES (?,'wise_aud','AUD','Groceries','Supermarket','Groceries','Supermarket',0.9,'confirmed','2026-07-02T00:00:00Z')", (tid,))
    q.commit()
    again = category_scan.raise_sample(q, limit=4, rng=random.Random(3))
    assert again["closed"] == 1 and again["raised"] == 1 and again["open"] == 4


def test_not_offered_to_bulk_or_rules_and_dismiss_accepts_not_sure(q):
    from database.review import bulk, rules
    for forbidden in ("confirm_category", "set_category"):
        assert forbidden not in rules.ALLOWED_ACTIONS and forbidden not in bulk.BULK_ACTIONS
    add_tx(q, "d1")
    item = raise_item(q, "d1")
    service.annotate(q, item)
    service.perform(q, item, "dismiss", {"reason": "not_sure"})
    assert cats(q, "d1") == ("Groceries", "Supermarket", 0.95)                                  # nothing changed on the transaction
    assert category_scan.raise_sample(q, limit=10)["raised"] == 0                        # a dismissed row is not raised again


def test_low_confidence_rows_are_sent_to_review_once_and_only_those(q):
    add_tx(q, "u1", conf=0.55)
    add_tx(q, "u2", conf=0.93)
    add_tx(q, "u3", conf=0.3)
    q.execute("UPDATE transactions SET state = 'REVERTED' WHERE id = 'u3'")
    add_tx(q, "u4", conf=0.3)
    q.execute("INSERT INTO category_feedback (id, source, currency, category, sub_category, verdict, reviewed_at) "
              "VALUES ('u4', 'wise_aud', 'AUD', 'Groceries', 'Supermarket', 'confirmed', '2026-07-02T00:00:00Z')")
    keys = [(i, "wise_aud", "AUD") for i in ("u1", "u1", "u2", "u3", "u4", "missing")]
    assert category_scan.raise_unsure(q, keys, 0) == 0
    assert category_scan.raise_unsure(q, keys, 0.8) == 1
    assert category_scan.raise_unsure(q, keys, 0.8) == 0
    item = q.execute("SELECT id FROM review_queue WHERE ref_key = 'wise_aud|AUD|u1'").fetchone()[0]
    assert "not sure" in service.annotate(q, item)["reason"]
