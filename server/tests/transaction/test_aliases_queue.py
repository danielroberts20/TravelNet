"""
test_aliases_queue.py — soft matching, friendly-name rules and the shared review queue.

Covers:
  similarity: card noise is stripped from merchant names; near names match; amounts are same / distant / unique
  review queue: items are unique per finder, a dismissed item is not raised again, counts, close and reopen
  alias rules: a rule names look-alikes, leaves unique amounts for review (once), never overwrites a manual name,
               is undone cleanly, and can be previewed without saving
  category hint: only the owner's reviewed answers are suggested, and a unique amount gets no suggestion
  routes: validation of names and places, the queue routes, the hint on the review sample
"""

import sys
import types
from contextlib import ExitStack
from unittest.mock import patch

# server/app/prompt.py is private and untracked, so it does not exist in CI.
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
from database.review.actions import ReviewActionsTable
from database.review.rules import ReviewRulesTable
from database.review.queue import ReviewQueueTable
from database.transaction.aliases import TransactionAliasesTable
from database.transaction.feedback import CategoryFeedbackTable
from database.transaction.lookalikes import lookalikes, load_candidates, suggest_category
from database.transaction.similarity import (
    DISTANT, SAME, UNIQUE, amount_relation, merchant_key, name_score,
)

GET_CONN_PATHS = [
    "database.review.rules.get_conn",
    "database.review.queue.get_conn",
    "database.transaction.aliases.get_conn",
    "database.transaction.feedback.get_conn",
    "upload.transaction.aliases.get_conn",
    "upload.transaction.review.get_conn",
    "upload.review_queue.get_conn",
    "database.review.actions.get_conn",
]


@pytest.fixture
def env(db):
    """One in-memory database behind every module that opens a connection, with all the tables these tests need."""
    db.executescript(
        """
        CREATE TABLE known_places (id INTEGER PRIMARY KEY, name TEXT);
        CREATE TABLE sub_places (id INTEGER PRIMARY KEY, known_place_id INTEGER NOT NULL, name TEXT);
        INSERT INTO known_places VALUES (1, 'Nomads St Kilda'), (2, 'Elsewhere');
        INSERT INTO sub_places VALUES (10, 1, 'Jekyll and Hyde'), (20, 2, 'Other');
        """
    )
    with ExitStack() as stack:
        for path in GET_CONN_PATHS:
            stack.enter_context(patch(path, side_effect=lambda read_only=False: db))
        feedback = CategoryFeedbackTable()
        feedback.init()
        queue = ReviewQueueTable()
        queue.init()
        ReviewActionsTable().init()
        ReviewRulesTable().init()
        aliases = TransactionAliasesTable()
        aliases.init()
        with patch("database.transaction.aliases.review_queue", queue):
            yield types.SimpleNamespace(db=db, queue=queue, aliases=aliases, feedback=feedback)


def add_tx(db, tx_id, merchant, amount, *, currency="AUD", source="revolut", category=None, sub_category=None,
           ts="2026-11-01T00:00:00Z", internal=0, description="Card payment"):
    db.execute(
        "INSERT INTO transactions (id, source, bank, timestamp, amount, currency, description, merchant, category, "
        "sub_category, is_internal, raw) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        (tx_id, source, "Revolut", ts, amount, currency, description, merchant, category, sub_category, internal, "{}"),
    )
    db.commit()   # an HTTPException inside a route's "with conn" rolls the shared test connection back


def review(env, tx_id, category, sub_category, *, source="revolut", currency="AUD"):
    env.db.execute(
        "INSERT INTO category_feedback (id, source, currency, category, sub_category, verdict, reviewed_at) "
        "VALUES (?,?,?,?,?,?,?)", (tx_id, source, currency, category, sub_category, "corrected", "2026-11-02T00:00:00Z"))
    env.db.commit()


# ───────────────────────────── similarity ─────────────────────────────

def test_merchant_key_strips_card_noise():
    assert merchant_key("SQ *VELUDO 12345 ST KILDA") == "veludo st kilda"
    assert merchant_key("Tst* The Local Pub") == "the local pub"
    assert merchant_key("  Uber   *Trip  ") == "uber trip"
    assert merchant_key(None) == ""


def test_name_score_close_names_match_and_different_names_do_not():
    assert name_score("VELUDO", "SQ *VELUDO 99887") == 1.0
    assert name_score("Veludo", "Veludo St Kilda") >= 0.85          # one name extends the other
    assert name_score("Woolworths 1234", "Woolworths") >= 0.85
    assert name_score("Woolworths", "Coles") < 0.5
    assert name_score("", "Coles") == 0.0


def test_amount_relation_bands():
    assert amount_relation(-24.0, -24.0) == SAME
    assert amount_relation(-28.0, -24.0) == SAME            # within 5 units
    assert amount_relation(-130.0, -120.0) == SAME          # within 25%
    assert amount_relation(-40.0, -24.0) == DISTANT         # not the same, not alarming
    assert amount_relation(-2400.0, -24.0) == UNIQUE        # 100x
    assert amount_relation(-2.0, -24.0) == UNIQUE           # tiny against usual
    assert amount_relation(24.0, -24.0) == DISTANT          # a refund is not the same event


# ───────────────────────────── review queue ─────────────────────────────

def test_queue_dedupes_and_never_reraises_a_dismissed_item(env):
    first = env.queue.add("finance", "unique_amount", "a|b|c", "Unusual amount", {"x": 1})
    assert first is not None
    assert env.queue.add("finance", "unique_amount", "a|b|c", "Unusual amount") is None
    env.queue.close(first, "dismissed", "fine")
    assert env.queue.add("finance", "unique_amount", "a|b|c", "Unusual amount") is None
    assert env.queue.list(status="open") == []
    [only] = env.queue.list(status="dismissed")
    assert only["payload"] == {"x": 1} and only["resolution"] == "fine"


def test_queue_counts_close_reopen_and_bad_input(env):
    env.queue.add("finance", "k1", "1", "t")
    env.queue.add("finance", "k1", "2", "t")
    env.queue.add("health", "k2", "1", "t")
    counts = env.queue.counts()
    assert counts["finance"] == {"total": 2, "kinds": {"k1": 2}, "snoozed": 0}
    assert counts["location"]["total"] == 0 and counts["health"]["total"] == 1
    item = env.queue.list(domain="health")[0]
    assert env.queue.close(item["id"], "resolved")["status"] == "resolved"
    assert env.queue.counts()["health"]["total"] == 0
    assert env.queue.reopen(item["id"])["status"] == "open"
    assert env.queue.close(9999, "resolved") is None
    with pytest.raises(ValueError):
        env.queue.add("nonsense", "k", "1", "t")
    with pytest.raises(ValueError):
        env.queue.close(item["id"], "open")


# ───────────────────────────── alias rules ─────────────────────────────

def seed_veludo(env):
    add_tx(env.db, "v1", "SQ *VELUDO", -24.0, ts="2026-11-01T10:00:00Z")
    add_tx(env.db, "v2", "VELUDO", -27.5, ts="2026-11-08T10:00:00Z")
    add_tx(env.db, "v3", "Veludo St Kilda", -22.0, ts="2026-11-15T10:00:00Z")
    add_tx(env.db, "v4", "VELUDO", -2400.0, ts="2026-11-20T10:00:00Z")           # a function booking: unique
    add_tx(env.db, "v5", "VELUDO", -24.0, currency="GBP", source="wise_gbp")     # another currency: not matched
    add_tx(env.db, "c1", "Coles", -24.0)
    add_tx(env.db, "t1", "Transfer to Veludo", -24.0, internal=1)                 # internal: never matched


def annotations(env):
    return {r["id"]: r for r in env.db.execute("SELECT * FROM transaction_annotations")}


def test_rule_names_lookalikes_and_flags_the_unique_amount_once(env):
    seed_veludo(env)
    made = env.aliases.create_rule("v1", "revolut", "AUD", friendly_name="Jekyll and Hyde",
                                   known_place_id=1, sub_place_id=10)
    assert made["applied"] == 3 and made["flagged"] == 1
    got = annotations(env)
    assert set(got) == {"v1", "v2", "v3"}
    assert all(r["display_name"] == "Jekyll and Hyde" and r["sub_place_id"] == 10 and r["origin"] == "rule"
               for r in got.values())
    [flag] = env.queue.list(domain="finance", kind="unique_amount")
    assert flag["payload"]["id"] == "v4" and flag["payload"]["usual_amount"] == -24.0
    # Running again changes nothing and raises nothing new.
    assert env.aliases.apply_rules() == {"applied": 0, "flagged": 0}
    assert len(env.queue.list(kind="unique_amount")) == 1


def test_new_matching_rows_are_named_on_the_next_apply(env):
    seed_veludo(env)
    env.aliases.create_rule("v1", "revolut", "AUD", friendly_name="Jekyll and Hyde", known_place_id=1, sub_place_id=None)
    add_tx(env.db, "v6", "SQ *VELUDO 5521", -26.0, ts="2026-12-01T00:00:00Z")
    assert env.aliases.apply_rules()["applied"] == 1
    assert annotations(env)["v6"]["display_name"] == "Jekyll and Hyde"


def test_manual_annotation_is_never_overwritten_and_replaces_a_rule(env):
    seed_veludo(env)
    env.aliases.set_manual("v2", "revolut", "AUD", display_name="Birthday drinks", known_place_id=None, sub_place_id=None)
    env.aliases.create_rule("v1", "revolut", "AUD", friendly_name="Jekyll and Hyde", known_place_id=None, sub_place_id=None)
    got = annotations(env)
    assert got["v2"]["display_name"] == "Birthday drinks" and got["v2"]["origin"] == "manual"
    assert got["v1"]["origin"] == "rule"
    env.aliases.set_manual("v1", "revolut", "AUD", display_name="Mine", known_place_id=None, sub_place_id=None)
    assert annotations(env)["v1"]["origin"] == "manual" and annotations(env)["v1"]["alias_id"] is None


def test_removing_a_rule_undoes_only_what_it_applied(env):
    seed_veludo(env)
    env.aliases.set_manual("v2", "revolut", "AUD", display_name="Mine", known_place_id=None, sub_place_id=None)
    made = env.aliases.create_rule("v1", "revolut", "AUD", friendly_name="Jekyll and Hyde", known_place_id=None, sub_place_id=None)
    assert env.aliases.remove_rule(made["id"]) == {"removed_annotations": 2}
    assert set(annotations(env)) == {"v2"}
    assert env.aliases.list_rules() == []
    assert env.aliases.remove_rule(made["id"]) is None


def test_preview_saves_nothing_and_counts_matches(env):
    seed_veludo(env)
    p = env.aliases.preview("v1", "revolut", "AUD")
    assert p["matches"] == 3 and p["unique"] == 1 and p["already_named"] == 0
    assert env.aliases.list_rules() == [] and annotations(env) == {}
    assert env.aliases.preview("nope", "revolut", "AUD") is None
    env.aliases.set_manual("v2", "revolut", "AUD", display_name="Mine", known_place_id=None, sub_place_id=None)
    assert env.aliases.preview("v1", "revolut", "AUD")["already_named"] == 1


def test_rule_needs_a_merchant_to_match_on(env):
    add_tx(env.db, "x1", None, -5.0, description=None)
    with pytest.raises(ValueError):
        env.aliases.create_rule("x1", "revolut", "AUD", friendly_name="X", known_place_id=None, sub_place_id=None)


# ───────────────────────────── category hint ─────────────────────────────

def test_suggestion_uses_only_owner_reviewed_look_alikes(env):
    add_tx(env.db, "p1", "Veludo", -24.0, category="Food & Drink", sub_category="Bars")      # model guess only
    add_tx(env.db, "p2", "Veludo", -26.0, category="Entertainment", sub_category="Events & Tickets")  # reviewed
    add_tx(env.db, "p3", "Veludo", -25.0)                                                    # the row being asked about
    review(env, "p2", "Entertainment", "Events & Tickets")
    cands = load_candidates(env.db)
    anchor = {"id": "p3", "source": "revolut", "currency": "AUD", "amount": -25.0, "merchant": "Veludo"}
    s = suggest_category(lookalikes(cands, anchor))
    assert (s["category"], s["sub_category"], s["count"]) == ("Entertainment", "Events & Tickets", 1)


def test_unique_amount_gets_no_suggestion(env):
    add_tx(env.db, "p1", "Veludo", -24.0, category="Food & Drink", sub_category="Bars")
    review(env, "p1", "Food & Drink", "Bars")
    anchor = {"id": "p9", "source": "revolut", "currency": "AUD", "amount": -2400.0, "merchant": "Veludo"}
    found = lookalikes(load_candidates(env.db), anchor)
    assert suggest_category(found) is None
    assert len(found[UNIQUE]) == 1


# ───────────────────────────── routes ─────────────────────────────

@pytest.fixture
def client(env):
    app.dependency_overrides[require_upload_token] = lambda: None
    try:
        with patch("upload.review_queue.queue", env.queue), patch("upload.transaction.aliases.aliases", env.aliases):
            with TestClient(app) as c:
                yield c
    finally:
        app.dependency_overrides.pop(require_upload_token, None)


def test_alias_routes_validate_names_and_places(client, env):
    seed_veludo(env)
    base = {"id": "v1", "source": "revolut", "currency": "AUD"}
    assert client.post("/upload/transaction/aliases", json=base).status_code == 400                      # nothing to give
    assert client.post("/upload/transaction/aliases", json={**base, "sub_place_id": 10}).status_code == 400  # no place
    bad = {**base, "friendly_name": "J&H", "known_place_id": 1, "sub_place_id": 20}
    assert client.post("/upload/transaction/aliases", json=bad).status_code == 400                       # wrong parent
    assert client.post("/upload/transaction/aliases", json={**base, "known_place_id": 99}).status_code == 400
    assert client.post("/upload/transaction/aliases", json={**base, "id": "zzz", "friendly_name": "J"}).status_code == 404
    ok = client.post("/upload/transaction/aliases", json={**base, "friendly_name": "J&H", "known_place_id": 1, "sub_place_id": 10})
    assert ok.status_code == 200, ok.text
    assert ok.json()["applied"] == 3
    assert len(client.get("/upload/transaction/aliases").json()["rules"]) == 1
    assert client.delete(f"/upload/transaction/aliases/{ok.json()['id']}").json() == {"removed_annotations": 3}
    assert client.delete("/upload/transaction/aliases/999").status_code == 404


def test_alias_preview_annotation_and_similar_routes(client, env):
    seed_veludo(env)
    key = {"id": "v1", "source": "revolut", "currency": "AUD"}
    assert client.post("/upload/transaction/aliases/preview", json=key).json()["matches"] == 3
    put = client.put("/upload/transaction/aliases/annotation", json={**key, "display_name": "Mine"})
    assert put.status_code == 200 and put.json()["origin"] == "manual"
    assert client.post("/upload/transaction/aliases/annotation/clear", json=key).json() == {"cleared": True}
    assert client.get("/upload/transaction/aliases/similar", params=key).json()["same"] == 2
    assert client.get("/upload/transaction/aliases/similar", params={**key, "id": "nope"}).status_code == 404


def test_queue_routes(client, env):
    env.queue.add("finance", "k", "1", "A")
    env.queue.add("health", "k", "2", "B")
    assert len(client.get("/upload/review-queue").json()["items"]) == 2
    assert len(client.get("/upload/review-queue", params={"domain": "health"}).json()["items"]) == 1
    assert client.get("/upload/review-queue", params={"domain": "x"}).status_code == 400
    assert client.get("/upload/review-queue", params={"status": "x"}).status_code == 400
    assert client.get("/upload/review-queue/counts").json()["finance"]["total"] == 1
    item = client.get("/upload/review-queue", params={"domain": "finance"}).json()["items"][0]
    done = client.post(f"/upload/review-queue/{item['id']}/dismiss", json={"resolution": "fine"})
    assert done.json()["status"] == "dismissed"
    assert client.get("/upload/review-queue", params={"domain": "finance"}).json()["items"] == []
    assert len(client.get("/upload/review-queue", params={"status": "all"}).json()["items"]) == 2
    assert client.post(f"/upload/review-queue/{item['id']}/reopen").json()["status"] == "open"
    assert client.post("/upload/review-queue/999/resolve").status_code == 404


def test_review_sample_carries_the_category_hint(client, env):
    add_tx(env.db, "p2", "Veludo", -26.0, category="Entertainment", sub_category="Events & Tickets", ts="2026-11-01T00:00:00Z")
    review(env, "p2", "Entertainment", "Events & Tickets")
    add_tx(env.db, "p3", "Veludo", -25.0, category="Food & Drink", sub_category="Bars", ts="2026-11-02T00:00:00Z")
    items = client.get("/upload/transaction/review/sample", params={"limit": 10}).json()["items"]
    [row] = [i for i in items if i["id"] == "p3"]
    assert row["hint"]["suggestion"]["category"] == "Entertainment"
    assert row["hint"]["unique"] is False and row["hint"]["similar"] == 1


def test_review_overhaul_routes_detail_action_undo_and_errors(client, env):
    item = env.queue.add("finance", "k1", "1", "t")
    got = client.get(f"/upload/review-queue/{item}")
    assert got.status_code == 200 and got.json()["item"]["explanation"] is None and got.json()["history"] == []
    assert client.get("/upload/review-queue/9999").status_code == 404
    assert client.post(f"/upload/review-queue/{item}/action", json={"action": "dismiss"}).status_code == 400      # no reason
    assert client.post(f"/upload/review-queue/{item}/action", json={"action": "bogus"}).status_code == 400
    done = client.post(f"/upload/review-queue/{item}/action", json={"action": "dismiss", "params": {"reason": "other", "note": "x"}})
    assert done.status_code == 200 and done.json()["item"]["status"] == "dismissed"
    assert client.post(f"/upload/review-queue/{item}/action", json={"action": "ask_later"}).status_code == 400   # closed
    undo = client.post(f"/upload/review-queue/actions/{done.json()['action_id']}/undo")
    assert undo.status_code == 200 and undo.json()["item"]["status"] == "open"
    assert client.post(f"/upload/review-queue/actions/{done.json()['action_id']}/undo").status_code == 400       # not twice
    assert client.post("/upload/review-queue/actions/9999/undo").status_code == 404
    assert [h["action"] for h in client.get(f"/upload/review-queue/{item}").json()["history"]] == ["dismiss", "undo"]
    assert client.get("/upload/review-queue", params={"order": "severity"}).status_code == 200
    assert client.get("/upload/review-queue", params={"order": "nope"}).status_code == 400
    # the original routes still work and now leave an audit row
    assert client.post(f"/upload/review-queue/{item}/resolve", json={"resolution": "done"}).json()["status"] == "resolved"
    assert client.post(f"/upload/review-queue/{item}/reopen").json()["status"] == "open"
    assert [h["action"] for h in client.get(f"/upload/review-queue/{item}").json()["history"]][-2:] == ["resolve", "reopen"]


def test_review_bulk_routes(client, env):
    a, b = (env.queue.add("finance", "k1", str(i), "t") for i in (1, 2))
    assert client.get("/upload/review-queue/groups").json() == {"groups": [], "singles": 0}
    assert client.get("/upload/review-queue/groups", params={"domain": "x"}).status_code == 400
    assert client.post("/upload/review-queue/bulk/preview", json={"item_ids": [a, b], "action": "edit"}).status_code == 400
    assert client.post("/upload/review-queue/bulk/preview", json={"item_ids": [], "action": "ask_later"}).status_code == 400
    prev = client.post("/upload/review-queue/bulk/preview", json={"item_ids": [a, b], "action": "ask_later"})
    assert prev.status_code == 200 and prev.json()["affected"] == 0         # these test items carry no explanation
    done = client.post("/upload/review-queue/bulk/apply", json={"item_ids": [a, b], "action": "dismiss", "params": {"reason": "other"}})
    assert done.status_code == 200 and len(done.json()["done"]) == 2 and done.json()["failed"] == []
    undo = client.post(f"/upload/review-queue/bulk/{done.json()['batch_id']}/undo")
    assert undo.json()["undone"] == 2
    assert client.post("/upload/review-queue/bulk/nope/undo").status_code == 404


def test_review_rule_routes(client, env):
    assert client.get("/upload/review-queue/rules").json() == {"rules": []}
    bad = {"group_key": "missing_in_manual|revolut|zero_amount|-", "action": "edit"}
    assert client.post("/upload/review-queue/rules/preview", json=bad).status_code == 400            # never edit
    assert client.post("/upload/review-queue/rules", json={**bad, "action": "dismiss"}).status_code == 400   # reason needed
    good = {**bad, "action": "dismiss", "params": {"reason": "zero_amount"}}
    assert client.post("/upload/review-queue/rules/preview", json=good).json()["would_cover"] == 0
    made = client.post("/upload/review-queue/rules", json=good)
    assert made.status_code == 200 and made.json()["rule"]["enabled"] is True and made.json()["rule"]["condition"]["max_severity"] == 50.0
    rid = made.json()["rule"]["id"]
    assert client.post("/upload/review-queue/rules", json=good).status_code == 400                    # same pattern twice
    off = client.post(f"/upload/review-queue/rules/{rid}", json={"enabled": False})
    assert off.json()["enabled"] is False
    assert client.post(f"/upload/review-queue/rules/{rid}", json={"clear_cap": True}).json()["condition"]["max_severity"] is None
    assert client.post("/upload/review-queue/rules/999", json={"enabled": True}).status_code == 404
    assert client.get("/upload/review-queue/auto-handled").json()["total"] == 0
    item = env.queue.add("finance", "k1", "1", "t")
    done = client.post(f"/upload/review-queue/{item}/action", json={"action": "ask_later"})
    assert done.status_code == 200 and done.json()["rule_offer"] is None


# ───────────────────────────── a payment and its tip are one visit ─────────────────────────────

BAR = "Py *Harbour Bar SPRINGFIELD"


def add_visit(env, card, base, tip, *, day, merchant=BAR, tip_currency="USD"):
    """A Wise card payment booked as a charge and a later tip: one card id, one description stating the total."""
    text = f"Card transaction of {base + tip:.2f} USD issued by {merchant}"
    add_tx(env.db, f"CARD-{card}#202606", merchant, -base, currency="USD", source="wise_usd",
           ts=f"2026-06-{day:02d}T13:00:00Z", description=text)
    add_tx(env.db, f"CARD-{card}", merchant, -tip if tip_currency == "USD" else -tip * 0.75, currency=tip_currency,
           source="wise_usd" if tip_currency == "USD" else "wise_gbp", ts=f"2026-06-{day + 1:02d}T01:00:00Z",
           description=text)


def seed_bar(env):
    for card, (base, tip) in enumerate([(14, 6), (35, 7), (28, 6), (21, 4), (21, 6), (42, 10)], start=1):
        add_visit(env, card, base, tip, day=card * 2)


def test_rule_made_from_a_tip_uses_visit_totals_and_flags_nothing(env):
    seed_bar(env)
    made = env.aliases.create_rule("CARD-3", "wise_usd", "USD", friendly_name="Harbour Bar", known_place_id=1,
                                   sub_place_id=None)
    assert made["applied"] == 12 and made["flagged"] == 0
    [rule] = env.aliases.list_rules()
    assert rule["amount_centre"] == -30.5 and rule["tol_pct"] == 0.75       # visits 20, 25, 27, 34, 42, 52
    assert env.queue.list(kind="unique_amount") == []


def test_preview_gives_the_range_a_rule_would_cover(env):
    seed_bar(env)
    p = env.aliases.preview("CARD-3", "wise_usd", "USD")
    assert (p["amount_centre"], p["amount_low"], p["amount_high"]) == (-30.5, 7.62, 53.38)
    assert p["matches"] == 12 and p["unique"] == 0


def test_given_tolerance_or_a_second_rule_keeps_the_picked_visit(env):
    seed_bar(env)
    env.aliases.create_rule("CARD-3", "wise_usd", "USD", friendly_name="Harbour Bar", known_place_id=None,
                            sub_place_id=None, tol_pct=0.1)
    env.aliases.create_rule("CARD-6", "wise_usd", "USD", friendly_name="Harbour Bar", known_place_id=None, sub_place_id=None)
    second, first = env.aliases.list_rules()
    assert first["amount_centre"] == -34.0 and first["tol_pct"] == 0.1
    assert second["amount_centre"] == -52.0 and second["tol_pct"] == 0.25


def test_little_history_keeps_the_picked_visit(env):
    add_visit(env, 1, 28, 6, day=2)
    env.aliases.create_rule("CARD-1", "wise_usd", "USD", friendly_name="Harbour Bar", known_place_id=None, sub_place_id=None)
    assert env.aliases.list_rules()[0]["amount_centre"] == -34.0


def test_a_tip_split_across_balances_joins_its_visit(env):
    seed_bar(env)
    add_visit(env, 9, 21, 6, day=20, tip_currency="GBP")
    env.aliases.create_rule("CARD-3", "wise_usd", "USD", friendly_name="Harbour Bar", known_place_id=None, sub_place_id=None)
    assert ("CARD-9" in annotations(env)) and env.queue.list(kind="unique_amount") == []


def test_an_unusual_visit_is_one_item_at_its_total(env):
    seed_bar(env)
    env.aliases.create_rule("CARD-3", "wise_usd", "USD", friendly_name="Harbour Bar", known_place_id=None, sub_place_id=None)
    add_visit(env, 20, 180, 20, day=24)
    assert env.aliases.apply_rules() == {"applied": 0, "flagged": 1}
    [flag] = env.queue.list(kind="unique_amount")
    assert flag["payload"]["amount"] == -200.0 and flag["payload"]["id"] == "CARD-20#202606"
    assert env.aliases.apply_rules()["flagged"] == 0


def test_an_answered_part_stops_the_visit_being_raised_again(env):
    seed_bar(env)
    env.aliases.create_rule("CARD-3", "wise_usd", "USD", friendly_name="Harbour Bar", known_place_id=None, sub_place_id=None)
    add_visit(env, 20, 180, 20, day=24)
    item = env.queue.add("finance", "unique_amount", "CARD-20|wise_usd|USD", "old item about the tip")
    env.queue.close(item, "dismissed")
    assert env.aliases.apply_rules()["flagged"] == 0


def test_manual_name_covers_the_tip_and_clear_removes_both(env):
    add_visit(env, 1, 28, 6, day=2)
    env.aliases.set_manual("CARD-1#202606", "wise_usd", "USD", display_name="Leaving do", known_place_id=None,
                           sub_place_id=None)
    assert {k: v["display_name"] for k, v in annotations(env).items()} == {
        "CARD-1#202606": "Leaving do", "CARD-1": "Leaving do"}
    assert env.aliases.clear("CARD-1", "wise_usd", "USD") and annotations(env) == {}


def test_a_late_tip_follows_the_name_given_by_hand(env):
    seed_bar(env)
    env.aliases.create_rule("CARD-3", "wise_usd", "USD", friendly_name="Harbour Bar", known_place_id=None, sub_place_id=None)
    add_visit(env, 30, 28, 6, day=26)
    env.db.execute("DELETE FROM transactions WHERE id = 'CARD-30'")
    env.db.commit()
    env.aliases.set_manual("CARD-30#202606", "wise_usd", "USD", display_name="Quiz night", known_place_id=None,
                           sub_place_id=None)
    add_tx(env.db, "CARD-30", BAR, -6.0, currency="USD", source="wise_usd", ts="2026-06-27T01:00:00Z",
           description=f"Card transaction of 34.00 USD issued by {BAR}")
    env.aliases.apply_rules()
    assert annotations(env)["CARD-30"]["display_name"] == "Quiz night"


def test_look_alikes_count_visits_not_rows(env):
    seed_bar(env)
    found = lookalikes(load_candidates(env.db), {"id": "CARD-3", "source": "wise_usd", "currency": "USD",
                                                 "amount": -6.0, "merchant": BAR})
    assert sum(len(found[k]) for k in (SAME, DISTANT, UNIQUE)) == 5 and not found[UNIQUE]
