"""
test_category_review.py — the owner's review of auto-categorised transactions.

Covers:
  the categorise flow's query no longer skips rows with a blank state (regression: every Wise row was skipped)
  category_feedback: confirm vs correct, the first guess is kept, the transaction is updated and protected
  sampling: reviewed and internal rows are left out, unsure rows come up more often
  learning: corrections become examples (spread over categories); merchants the owner decided are reused
  the review routes: valid pairs only, unknown transaction, stats
"""

import random
import sqlite3
import sys
import types
from unittest.mock import patch

# server/app/prompt.py is private and untracked, so it does not exist in CI. Use a stand-in with the same two placeholders.
try:
    import prompt  # noqa: F401
except ImportError:
    _stub = types.ModuleType("prompt")
    _stub.TRANSACTION_PROMPT = "CATEGORIES:\n{category_block}\nPAIRS:\n{valid_pairs_block}\n"
    sys.modules["prompt"] = _stub

import pytest
from fastapi.testclient import TestClient

from auth import require_upload_token
from conftest import app
from database.transaction import feedback as fb
from database.transaction.feedback import CategoryFeedbackTable, normalise_merchant
from scheduled_tasks import categorise_transactions as flow


@pytest.fixture
def tbl(db):
    with patch("database.transaction.feedback.get_conn", side_effect=lambda read_only=False: db):
        t = CategoryFeedbackTable()
        t.init()
        yield t


def add_tx(db, tx_id, *, source="wise_usd", currency="USD", amount=-5.0, merchant=None, description="Card payment",
           category=None, sub_category=None, confidence=None, state=None, is_internal=0, ts="2026-07-01T00:00:00Z"):
    db.execute(
        "INSERT INTO transactions (id, source, bank, timestamp, amount, currency, description, merchant, category, "
        "sub_category, confidence, state, is_internal, raw) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (tx_id, source, "Wise", ts, amount, currency, description, merchant, category, sub_category, confidence,
         state, is_internal, "{}"),
    )
    db.commit()


def tx(db, tx_id):
    return dict(db.execute("SELECT * FROM transactions WHERE id = ?", (tx_id,)).fetchone())


# ---------------------------------------------------------------------------------------------------- the flow's query

def test_flow_query_picks_up_rows_with_no_state(db):
    """Regression: Wise rows have state NULL, and `state != 'PENDING'` is NULL (not true) for them."""
    add_tx(db, "wise-1", state=None)
    add_tx(db, "rev-1", source="revolut", state="COMPLETED")
    add_tx(db, "pend", source="revolut", state="PENDING")
    with patch.object(flow, "get_conn", side_effect=lambda read_only=False: db):
        ids = {t["id"] for t in flow.get_uncategorised_transactions.fn()}
    assert ids == {"wise-1", "rev-1"}


# ---------------------------------------------------------------------------------------------------- recording

def test_confirming_keeps_the_category_and_protects_it(tbl, db):
    add_tx(db, "a", category="Food & Dining", sub_category="Cafe", confidence=0.7)
    saved = tbl.record_review("a", "wise_usd", "USD", "Food & Dining", "Cafe")
    assert saved["verdict"] == "confirmed"
    row = tx(db, "a")
    assert (row["category"], row["sub_category"], row["confidence"]) == ("Food & Dining", "Cafe", 1.0)


def test_correcting_changes_the_transaction_and_remembers_the_models_guess(tbl, db):
    add_tx(db, "a", category="Shopping", sub_category="General Retail", confidence=0.6)
    saved = tbl.record_review("a", "wise_usd", "USD", "Groceries", "Supermarket")
    assert saved["verdict"] == "corrected"
    assert (saved["original_category"], saved["original_sub_category"]) == ("Shopping", "General Retail")
    assert tx(db, "a")["category"] == "Groceries"
    assert tx(db, "a")["confidence"] == 1.0


def test_changing_your_mind_keeps_the_first_guess_for_scoring(tbl, db):
    add_tx(db, "a", category="Shopping", sub_category="General Retail", confidence=0.6)
    tbl.record_review("a", "wise_usd", "USD", "Groceries", "Supermarket")
    again = tbl.record_review("a", "wise_usd", "USD", "Shopping", "General Retail")
    assert again["verdict"] == "confirmed"          # matches what the model first said
    assert again["original_category"] == "Shopping"
    assert db.execute("SELECT COUNT(*) FROM category_feedback").fetchone()[0] == 1


def test_unknown_transaction_returns_none(tbl):
    assert tbl.record_review("nope", "wise_usd", "USD", "Groceries", "Supermarket") is None


def test_a_reviewed_row_is_not_picked_up_by_the_flow_again(tbl, db):
    add_tx(db, "a", category="Shopping", sub_category="General Retail", confidence=0.3)
    tbl.record_review("a", "wise_usd", "USD", "Groceries", "Supermarket")
    with patch.object(flow, "get_conn", side_effect=lambda read_only=False: db):
        assert flow.get_uncategorised_transactions.fn() == []


# ---------------------------------------------------------------------------------------------------- sampling

def test_sample_skips_reviewed_internal_pending_and_uncategorised(tbl, db):
    add_tx(db, "ok", category="Groceries", sub_category="Supermarket", confidence=0.95)
    add_tx(db, "done", category="Groceries", sub_category="Supermarket", confidence=0.95)
    add_tx(db, "internal", category="Transfers", sub_category="Internal Transfer", confidence=1.0, is_internal=1)
    add_tx(db, "pending", category="Groceries", sub_category="Supermarket", confidence=0.9, state="PENDING")
    add_tx(db, "blank")
    tbl.record_review("done", "wise_usd", "USD", "Groceries", "Supermarket")
    assert [r["id"] for r in tbl.sample(10)] == ["ok"]


def test_sample_respects_the_limit(tbl, db):
    for i in range(12):
        add_tx(db, f"t{i}", category="Groceries", sub_category="Supermarket", confidence=0.95)
    assert len(tbl.sample(5)) == 5


def test_unsure_rows_come_up_more_often(tbl, db):
    for i in range(20):
        add_tx(db, f"sure{i}", category="Groceries", sub_category="Supermarket", confidence=0.95)
    for i in range(20):
        add_tx(db, f"unsure{i}", category="Shopping", sub_category="General Retail", confidence=0.6)
    rng = random.Random(7)
    unsure = sum(r["id"].startswith("unsure") for _ in range(200) for r in tbl.sample(5, rng))
    # 25 of 1000 shown rows would be unsure by chance if weights were equal; 4x weight should push well past half.
    assert unsure > 0.6 * 200 * 5


# ---------------------------------------------------------------------------------------------------- learning

def test_examples_are_corrections_only_and_spread_across_categories(tbl, db):
    for i in range(5):
        add_tx(db, f"g{i}", category="Shopping", sub_category="General Retail", confidence=0.6, merchant=f"Shop {i}")
        tbl.record_review(f"g{i}", "wise_usd", "USD", "Groceries", "Supermarket")
    add_tx(db, "f0", category="Shopping", sub_category="General Retail", confidence=0.6, merchant="Cafe")
    tbl.record_review("f0", "wise_usd", "USD", "Food & Dining", "Cafe")
    add_tx(db, "ok", category="Groceries", sub_category="Supermarket", confidence=0.9)
    tbl.record_review("ok", "wise_usd", "USD", "Groceries", "Supermarket")        # a confirmation: not an example
    got = tbl.examples(limit=3)
    assert len(got) == 3
    assert {e["category"] for e in got} == {"Groceries", "Food & Dining"}         # not three Groceries


def test_known_merchants_reuses_a_single_answer_and_separates_directions(tbl, db):
    add_tx(db, "a", merchant="Uber   *Trip", category="Shopping", sub_category="General Retail", confidence=0.5)
    tbl.record_review("a", "wise_usd", "USD", "Transportation", "Ride-share")
    add_tx(db, "b", merchant="Alex", amount=-20.0, category="Shopping", sub_category="General Retail", confidence=0.5)
    tbl.record_review("b", "wise_usd", "USD", "Friends & Family", "Reimbursement Given")
    known = tbl.known_merchants()
    assert known[("uber *trip", -1)] == ("Transportation", "Ride-share")
    assert ("uber *trip", 1) not in known                                          # a refund is not assumed
    assert known[("alex", -1)] == ("Friends & Family", "Reimbursement Given")


def test_known_merchants_leaves_out_a_merchant_with_two_answers(tbl, db):
    add_tx(db, "a", merchant="Corner Shop", category="Shopping", sub_category="General Retail", confidence=0.5)
    add_tx(db, "b", merchant="corner  shop", category="Shopping", sub_category="General Retail", confidence=0.5)
    tbl.record_review("a", "wise_usd", "USD", "Groceries", "Supermarket")
    tbl.record_review("b", "wise_usd", "USD", "Food & Dining", "Takeaway / Delivery")
    assert ("corner shop", -1) not in tbl.known_merchants()


def test_split_known_merchants_answers_matches_and_leaves_the_rest():
    known = {("uber *trip", -1): ("Transportation", "Ride-share")}
    rows = [
        {"id": "1", "source": "w", "currency": "USD", "merchant": "UBER  *Trip", "amount": -9.0},
        {"id": "2", "source": "w", "currency": "USD", "merchant": "UBER  *Trip", "amount": 9.0},     # refund
        {"id": "3", "source": "w", "currency": "USD", "merchant": None, "amount": -1.0},
    ]
    answered, remaining = flow.split_known_merchants(rows, known)
    assert [a["id"] for a in answered] == ["1"]
    assert answered[0]["confidence"] == 1.0 and answered[0]["src"] == "w" and answered[0]["cur"] == "USD"
    assert [r["id"] for r in remaining] == ["2", "3"]


def test_examples_block_is_empty_without_corrections_and_sends_only_the_amount_sign():
    assert flow.format_examples_block([]) == ""
    block = flow.format_examples_block([{
        "description": "Card transaction of 21.59 USD issued by Sq *Cup", "merchant": "Sq *Cup", "payee": None,
        "amount": -3.4, "currency": "USD", "transaction_type": "DEBIT", "transaction_detail": "CARD_PAYMENT",
        "category": "Food & Dining", "sub_category": "Cafe",
    }])
    assert "'amt': -1" in block and "3.4" not in block
    assert "category: Food & Dining, sub_category: Cafe" in block


def test_prompt_gets_the_examples_after_the_fixed_text():
    from llm.provider.openai import OpenAIProvider
    p = OpenAIProvider()
    assert p.build_transaction_prompt() == p.build_transaction_prompt("")
    assert p.build_transaction_prompt("### OWNER'S PAST CORRECTIONS\nx\n").endswith("x\n")


# ---------------------------------------------------------------------------------------------------- stats

def test_stats_count_agreement_and_what_is_waiting(tbl, db):
    add_tx(db, "a", category="Groceries", sub_category="Supermarket", confidence=0.9)
    add_tx(db, "b", category="Shopping", sub_category="General Retail", confidence=0.6)
    add_tx(db, "c", category="Groceries", sub_category="Supermarket", confidence=0.9)
    tbl.record_review("a", "wise_usd", "USD", "Groceries", "Supermarket")
    tbl.record_review("b", "wise_usd", "USD", "Food & Dining", "Takeaway / Delivery")
    s = tbl.stats()
    assert (s["reviewed"], s["confirmed"], s["corrected"], s["waiting"]) == (2, 1, 1, 1)
    assert s["agreement"] == 0.5
    assert {r["category"] for r in s["by_category"]} == {"Groceries", "Shopping"}


def test_normalise_merchant():
    assert normalise_merchant("  Uber   *Trip ") == "uber *trip"
    assert normalise_merchant(None) == ""


# ---------------------------------------------------------------------------------------------------- routes

@pytest.fixture
def client(tbl):
    app.dependency_overrides[require_upload_token] = lambda: None
    try:
        with TestClient(app) as c:
            yield c
    finally:
        app.dependency_overrides.pop(require_upload_token, None)


def test_route_saves_a_correction_and_rejects_a_mismatched_pair(client, db):
    add_tx(db, "a", category="Shopping", sub_category="General Retail", confidence=0.6)
    body = {"id": "a", "source": "wise_usd", "currency": "USD", "category": "Groceries", "sub_category": "Supermarket"}
    ok = client.post("/upload/transaction/review", json=body)
    assert ok.status_code == 200 and ok.json()["verdict"] == "corrected"
    bad = client.post("/upload/transaction/review", json={**body, "sub_category": "Rent"})
    assert bad.status_code == 400


def test_route_unknown_transaction_is_404(client):
    body = {"id": "zzz", "source": "wise_usd", "currency": "USD", "category": "Groceries", "sub_category": "Supermarket"}
    assert client.post("/upload/transaction/review", json=body).status_code == 404


def test_route_sample_categories_and_stats(client, db):
    add_tx(db, "a", category="Groceries", sub_category="Supermarket", confidence=0.9)
    sample = client.get("/upload/transaction/review/sample?limit=5").json()["items"]
    assert [r["id"] for r in sample] == ["a"]
    cats = client.get("/upload/transaction/review/categories").json()["categories"]
    assert "Supermarket" in cats["Groceries"]
    assert client.get("/upload/transaction/review/stats").json()["waiting"] == 1
    assert client.get("/upload/transaction/review/sample?limit=0").status_code == 422
