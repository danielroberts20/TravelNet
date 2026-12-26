"""Recent actions: what is listed, when Undo is offered, and undoing a spot check answer. All data here is invented."""

import sqlite3
import sys
import types
from unittest.mock import patch

import pytest

try:
    import prompt  # noqa: F401
except ImportError:  # server/app/prompt.py is private and absent in CI
    _stub = types.ModuleType("prompt")
    _stub.TRANSACTION_PROMPT = "CATEGORIES:\n{category_block}\nPAIRS:\n{valid_pairs_block}\n"
    sys.modules["prompt"] = _stub

from database.review import bulk, history, service
from database.review.actions import ReviewActionsTable
from database.review.queue import ReviewQueueTable
from database.review.registry import Conflict
from database.review.rules import ReviewRulesTable
from database.transaction.feedback import CategoryFeedbackTable


@pytest.fixture
def env():
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.execute("CREATE TABLE transactions (id TEXT, source TEXT, currency TEXT, timestamp TEXT, amount REAL, merchant TEXT, "
               "description TEXT, category TEXT, sub_category TEXT, confidence REAL)")
    queue, feedback = ReviewQueueTable(), CategoryFeedbackTable()
    modules = ("database.review.queue", "database.review.actions", "database.review.rules", "database.transaction.feedback")
    patches = [patch(f"{m}.get_conn", side_effect=lambda read_only=False: db) for m in modules]
    for p in patches:
        p.start()
    queue.init()
    ReviewActionsTable().init()
    ReviewRulesTable().init()
    feedback.init()
    yield types.SimpleNamespace(db=db, queue=queue, feedback=feedback)
    for p in patches:
        p.stop()


def card(env, ref, domain="health"):
    return env.queue.add(domain, "test_kind", ref, f"Card {ref}", {})


def tx(env, tx_id="t1", category="Shopping", sub="General Retail"):
    env.db.execute("INSERT INTO transactions VALUES (?, 'revolut', 'AUD', '2031-03-01T10:00:00Z', -4.5, 'Invented Shop', "
                   "'Card payment', ?, ?, 0.6)", (tx_id, category, sub))


def category_of(env, tx_id="t1"):
    r = env.db.execute("SELECT category, sub_category, confidence FROM transactions WHERE id = ?", (tx_id,)).fetchone()
    return tuple(r)


def answer(env, category="Groceries", sub="Supermarket", tx_id="t1"):
    env.feedback.record_review(tx_id, "revolut", "AUD", category, sub)


def test_answers_are_listed_newest_first_for_their_hub_only(env):
    a, b, other = card(env, "a"), card(env, "b"), card(env, "c", domain="location")
    service.perform(env.db, a, "ask_later")
    service.perform(env.db, b, "dismiss", {"reason": "known_quirk"})
    service.perform(env.db, other, "ask_later")
    out = history.recent(env.db, "health")
    assert [(e["title"], e["what"], e["can_undo"]) for e in out["items"]] == [
        ("Card b", "Dismissed: known quirk", True), ("Card a", "Asked for later", True)]
    assert out["more"] is False
    assert history.recent(env.db, "health", limit=1)["more"] is True


def test_only_the_newest_answer_on_a_card_can_be_undone(env):
    a = card(env, "a")
    first = service.perform(env.db, a, "ask_later")["action_id"]
    second = service.perform(env.db, a, "dismiss", {"reason": "known_quirk"})["action_id"]
    newer, older = history.recent(env.db, "health")["items"]
    assert (newer["id"], newer["can_undo"]) == (second, True)
    assert (older["id"], older["can_undo"], older["note"]) == (first, False, history._NEWER)
    service.undo(env.db, second)
    newer, older = history.recent(env.db, "health")["items"]
    assert (newer["can_undo"], newer["note"], older["can_undo"]) == (False, "Undone", True)


def test_a_snooze_that_ended_offers_no_undo(env):
    a = card(env, "a")
    service.perform(env.db, a, "snooze", {"until": "2031-01-01"})
    assert history.recent(env.db, "health")["items"][0]["can_undo"] is True
    service.wake_snoozed(env.db, today=__import__("datetime").date(2031, 1, 2))
    [entry] = history.recent(env.db, "health")["items"]
    assert (entry["can_undo"], entry["note"]) == (False, "The snooze has ended.")


def test_a_bulk_apply_is_one_entry(env):
    for ref in "abc":       # cards with no explanation are refused by bulk.apply, so write the batch the way it does
        service.perform(env.db, card(env, ref), "ask_later", batch_id="abc123")
    [entry] = history.recent(env.db, "health")["items"]
    assert (entry["kind"], entry["id"], entry["count"], entry["title"]) == ("batch", "abc123", 3, "3 cards together")
    bulk.undo(env.db, "abc123")
    [entry] = history.recent(env.db, "health")["items"]
    assert (entry["can_undo"], entry["note"]) == (False, "Undone")


def test_a_spot_check_answer_is_listed_and_undone(env):
    tx(env)
    answer(env)
    [entry] = history.recent(env.db, "finance")["items"]
    assert (entry["kind"], entry["what"], entry["title"], entry["tx"]) == (
        "category", "Changed to Groceries / Supermarket", "Invented Shop · -4.50 AUD · 2031-03-01", "revolut|AUD|t1")
    assert history.recent(env.db, "health")["items"] == []
    history.undo_category_answer(env.db, entry["id"])
    assert category_of(env) == ("Shopping", "General Retail", 0.6)
    assert env.db.execute("SELECT COUNT(*) FROM category_feedback").fetchone()[0] == 0
    [entry] = history.recent(env.db, "finance")["items"]
    assert (entry["can_undo"], entry["note"]) == (False, "Undone")
    with pytest.raises(ValueError):
        history.undo_category_answer(env.db, entry["id"])


def test_two_answers_are_undone_newest_first(env):
    tx(env)
    answer(env)
    answer(env, "Food & Dining", "Cafe")
    newer, older = history.recent(env.db, "finance")["items"]
    assert older["can_undo"] is False
    with pytest.raises(ValueError):
        history.undo_category_answer(env.db, older["id"])
    history.undo_category_answer(env.db, newer["id"])
    assert category_of(env)[:2] == ("Groceries", "Supermarket")
    history.undo_category_answer(env.db, older["id"])
    assert category_of(env) == ("Shopping", "General Retail", 0.6)


def test_a_category_changed_elsewhere_is_left_alone(env):
    tx(env)
    answer(env)
    env.db.execute("UPDATE transactions SET category = 'Travel', sub_category = 'Flights'")
    [entry] = history.recent(env.db, "finance")["items"]
    with pytest.raises(Conflict):
        history.undo_category_answer(env.db, entry["id"])
    assert category_of(env)[:2] == ("Travel", "Flights")
    assert env.db.execute("SELECT COUNT(*) FROM category_feedback").fetchone()[0] == 1


def test_an_unknown_answer(env):
    with pytest.raises(service.NotFound):
        history.undo_category_answer(env.db, 99)
