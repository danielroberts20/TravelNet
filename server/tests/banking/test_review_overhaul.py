"""
Review overhaul, phase 1: explanations and suggestions for the five txn_mismatch types, the audit log, and apply/undo.

Everything runs on an in-memory database built from the real table DDL. The one action that writes to a money row
(`edit`) is tested for its before/after values, the GBP recompute, the snapshot call and the refusal to undo over a
row that changed.
"""

import json
from datetime import date
from unittest.mock import patch

import pytest

from bank_fixtures import add_account, queue_tables
from banking.reconcile import raise_flags, reconcile
from database.review import service
from database.review.registry import Conflict

BASE = "id, source, bank, timestamp, amount, currency, raw"


def txn(db, i, day, amount, desc="Tesco", cur="GBP", source="revolut", provider=None, fees=0.0, gbp=None, **extra):
    cols = {"id": i, "source": source, "bank": "Revolut", "timestamp": f"{day}T10:00:00Z", "amount": amount,
            "currency": cur, "description": desc, "fees": fees, "amount_gbp": gbp, "raw": "{}", "provider": provider, **extra}
    db.execute(f"INSERT INTO transactions ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})", tuple(cols.values()))
    db.commit()


def flag(db, api, manual):
    """Run the matcher on rows already inserted and raise the flags; returns the open item ids."""
    rows = lambda p: [dict(r) for r in db.execute(f"SELECT * FROM transactions WHERE provider {p}").fetchall()]  # noqa: E731
    result = reconcile(rows("IS NOT NULL"), rows("IS NULL"))
    raise_flags(result, db)
    db.commit()
    return [r[0] for r in db.execute("SELECT id FROM review_queue ORDER BY id").fetchall()], result


def of_type(db, typ):
    """The id of the open item with this flag type (there must be exactly one)."""
    ids = [r[0] for r in db.execute("SELECT id FROM review_queue WHERE json_extract(payload, '$.type') = ?", (typ,)).fetchall()]
    assert len(ids) == 1, (typ, ids)
    return ids[0]


@pytest.fixture
def q(db):
    queue_tables(db)
    return db


def test_every_flag_type_explains_itself_and_stores_columns(q):
    # amount_mismatch (3% over), date_mismatch (Fri vs Mon), weak_match, missing_in_manual, missing_in_api
    txn(q, "a1", "2026-11-02", -10.00, "Veludo Cafe", provider="endute"); txn(q, "m1", "2026-11-02", -10.20, "Veludo Cafe")
    txn(q, "a2", "2026-11-06", -20.00, "Ikea", provider="endute");        txn(q, "m2", "2026-11-09", -20.00, "Ikea")
    txn(q, "a3", "2026-11-10", -15.00, "Veludo Cafe", provider="endute"); txn(q, "m3", "2026-11-13", -15.30, "Veludo Cafe")
    txn(q, "a4", "2026-11-20", -7.00, "Only API", provider="endute")
    txn(q, "m5", "2026-11-25", -9.00, "Only Statement")
    ids, result = flag(q, None, None)
    types = {f.type for f in result.flags}
    assert types == {"amount_mismatch", "date_mismatch", "weak_match", "missing_in_manual", "missing_in_api"}
    for i in ids:
        ex = service.annotate(q, i)
        assert ex["headline"] and ex["reason"] and ex["actions"] and ex["suggestion"]["confidence"] in ("high", "medium", "low")
        row = q.execute("SELECT suggested_action, confidence, reason_code, group_key, severity FROM review_queue WHERE id = ?", (i,)).fetchone()
        assert row["suggested_action"] == ex["suggestion"]["action"] and row["group_key"] == ex["group_key"]
        assert row["severity"] is not None and json.loads(q.execute("SELECT explanation FROM review_queue WHERE id=?", (i,)).fetchone()[0])["hash"] == ex["hash"]


def test_amount_mismatch_headline_diff_and_edit_offer(q):
    txn(q, "a1", "2026-08-14", -100.00, "Shop", cur="USD", provider="endute", gbp=-76.0)
    txn(q, "m1", "2026-08-14", -102.00, "Shop", cur="USD", gbp=-77.5)
    ids, _ = flag(q, None, None)
    ex = service.annotate(q, ids[0])
    assert ex["type"] == "amount_mismatch" and "100.00 USD" in ex["headline"] and "102.00 USD" in ex["headline"]
    assert ex["evidence"]["diff"]["amount"] == -2.0 and ex["evidence"]["diff"]["percent"] == -2.0 and ex["evidence"]["diff"]["days"] == 0
    assert any(r["field"] == "Amount" and r["differs"] for r in ex["evidence"]["rows"])
    acts = {a["id"]: a for a in ex["actions"]}
    assert {"accept_api", "accept_statement", "edit", "dismiss", "snooze", "ask_later"} <= set(acts)
    assert acts["edit"]["defaults"] == {"amount": -100.0} and "from -102.00 to -100.00 USD" in acts["edit"]["consequence"]
    assert ex["suggestion"]["confidence"] == "low"          # 2% with no known cause: no guess dressed up as one


def test_small_gap_is_rounding_and_suggests_accept_api_with_high_confidence(q):
    txn(q, "a1", "2026-11-02", -10.00, "Veludo Cafe", provider="endute"); txn(q, "m1", "2026-11-02", -10.06, "Veludo Cafe")
    ids, _ = flag(q, None, None)
    ex = service.annotate(q, ids[0])
    assert ex["cause"]["code"] == "rounding" and ex["suggestion"] == {**ex["suggestion"], "action": "accept_api", "confidence": "high"}


def test_date_mismatch_over_a_weekend_is_high_confidence_accept_api(q):
    txn(q, "a2", "2026-11-06", -20.00, "Ikea", provider="endute"); txn(q, "m2", "2026-11-09", -20.00, "Ikea")
    ids, _ = flag(q, None, None)
    ex = service.annotate(q, ids[0])
    assert ex["cause"]["code"] == "weekend" and ex["suggestion"]["action"] == "accept_api" and ex["suggestion"]["confidence"] == "high"
    assert ex["evidence"]["diff"]["days"] == -3


def test_date_basis_uses_the_apis_value_date(q):
    txn(q, "a2", "2026-11-06", -20.00, "Ikea", provider="endute", value_date="2026-11-10"); txn(q, "m2", "2026-11-10", -20.00, "Ikea")
    ids, _ = flag(q, None, None)
    assert service.annotate(q, ids[0])["cause"]["code"] == "date_basis"


def test_missing_in_manual_after_the_statement_ends_suggests_snooze_until_upload(q):
    txn(q, "a1", "2026-11-20", -7.00, "Only API", provider="endute")
    txn(q, "m1", "2026-11-01", -3.00, "Old row")
    ids, _ = flag(q, None, None)
    ex = service.annotate(q, of_type(q, "missing_in_manual"))
    assert ex["cause"]["code"] == "statement_not_uploaded" and ex["suggestion"]["action"] == "snooze" and ex["suggestion"]["confidence"] == "high"
    assert "api" not in {a["id"] for a in ex["actions"] if a["id"] == "edit"}      # nothing to edit: there is no statement row


def test_missing_in_api_before_the_link_date_suggests_dismiss(q):
    aid = add_account(q, mode="shadow", bank="Revolut", source_label="revolut", start_date="2026-06-01")
    q.execute(f"INSERT INTO transactions_staging ({BASE}, bank_account_id) VALUES ('s1','e','Revolut','2026-10-01T10:00:00Z',-1,'GBP','{{}}',?)", (aid,))
    txn(q, "m1", "2026-06-10", -9.00, "Before link")
    flag(q, None, None)
    ex = service.annotate(q, of_type(q, "missing_in_api"))
    assert ex["cause"]["code"] == "before_link" and ex["suggestion"]["action"] == "dismiss"
    assert ex["suggestion"]["params"] == {"reason": "before_link_date"} and ex["account"]["mode"] == "shadow"


def test_accept_api_closes_records_before_after_and_undo_reopens(q):
    txn(q, "a1", "2026-11-02", -10.00, "Veludo Cafe", provider="endute"); txn(q, "m1", "2026-11-02", -10.06, "Veludo Cafe")
    (item,), _ = flag(q, None, None)
    out = service.perform(q, item, "accept_api")
    assert out["item"]["status"] == "resolved" and out["item"]["resolved_by"] == "manual"
    log = service.detail(q, item)["history"][0]
    assert log["action"] == "accept_api" and log["before"]["status"] == "open" and log["after"]["status"] == "resolved"
    assert q.execute("SELECT amount FROM transactions WHERE id='m1'").fetchone()[0] == -10.06          # money rows untouched
    with pytest.raises(ValueError):
        service.perform(q, item, "accept_api")                                                       # already closed
    back = service.undo(q, out["action_id"])
    assert back["item"]["status"] == "open" and back["item"]["resolution"] is None
    hist = service.detail(q, item)["history"]
    assert [h["action"] for h in hist] == ["accept_api", "undo"] and hist[0]["undone_by"] == hist[1]["id"]
    with pytest.raises(ValueError):
        service.undo(q, out["action_id"])                                                            # not twice


def test_dismiss_needs_a_listed_reason_and_is_never_raised_again(q):
    txn(q, "a1", "2026-11-02", -10.00, "Veludo Cafe", provider="endute"); txn(q, "m1", "2026-11-02", -10.20, "Veludo Cafe")
    (item,), _ = flag(q, None, None)
    with pytest.raises(ValueError):
        service.perform(q, item, "dismiss", {"reason": "because"})
    out = service.perform(q, item, "dismiss", {"reason": "known_quirk", "note": "bank rounds up"})
    assert out["item"]["status"] == "dismissed" and out["item"]["resolution"] == "known_quirk: bank rounds up"
    assert raise_flags(reconcile([dict(r) for r in q.execute("SELECT * FROM transactions WHERE provider IS NOT NULL")],
                                 [dict(r) for r in q.execute("SELECT * FROM transactions WHERE provider IS NULL")]), q) == 0


def test_an_action_the_item_does_not_offer_is_refused(q):
    txn(q, "a1", "2026-11-20", -7.00, "Only API", provider="endute")
    (item,), _ = flag(q, None, None)
    with pytest.raises(ValueError):
        service.perform(q, item, "edit", {"amount": -8})            # no statement row to edit
    with pytest.raises(ValueError):
        service.perform(q, item, "delete")


def test_edit_writes_the_ledger_with_a_snapshot_and_undo_restores_it(q):
    txn(q, "a1", "2026-08-14", -100.00, "Shop", cur="USD", provider="endute", gbp=-76.0)
    txn(q, "m1", "2026-08-14", -102.00, "Shop", cur="USD", gbp=-77.5, amount_normalised=-30.0)
    (item,), _ = flag(q, None, None)
    snaps = []
    with patch("database.review.txn_mismatch.convert_to_gbp", return_value=-76.1):
        out = service.perform(q, item, "edit", {"amount": -100.0}, snapshot=lambda: snaps.append(1) or "/data/backups/x.db")
    row = dict(q.execute("SELECT * FROM transactions WHERE id='m1'").fetchone())
    assert row["amount"] == -100.0 and row["amount_gbp"] == -76.1 and round(row["amount_normalised"], 2) == -29.41
    assert snaps == [1] and out["item"]["status"] == "resolved"
    log = service.detail(q, item)["history"][0]
    assert log["snapshot"] == "/data/backups/x.db"
    assert log["after"]["ledger"]["before"]["amount"] == -102.0 and log["after"]["ledger"]["after"]["amount"] == -100.0
    service.undo(q, out["action_id"])
    row = dict(q.execute("SELECT * FROM transactions WHERE id='m1'").fetchone())
    assert (row["amount"], row["amount_gbp"], row["amount_normalised"]) == (-102.0, -77.5, -30.0)
    assert q.execute("SELECT status FROM review_queue WHERE id=?", (item,)).fetchone()[0] == "open"


def test_edit_undo_refuses_when_the_row_changed_since(q):
    txn(q, "a1", "2026-08-14", -100.00, "Shop", cur="USD", provider="endute", gbp=-76.0)
    txn(q, "m1", "2026-08-14", -102.00, "Shop", cur="USD", gbp=-77.5)
    (item,), _ = flag(q, None, None)
    with patch("database.review.txn_mismatch.convert_to_gbp", return_value=-76.1):
        out = service.perform(q, item, "edit", {"amount": -100.0})
    q.execute("UPDATE transactions SET amount = -101 WHERE id = 'm1'"); q.commit()
    with pytest.raises(Conflict):
        service.undo(q, out["action_id"])
    assert q.execute("SELECT amount FROM transactions WHERE id='m1'").fetchone()[0] == -101        # nothing overwritten
    assert q.execute("SELECT status FROM review_queue WHERE id=?", (item,)).fetchone()[0] == "resolved"


def test_edit_validation(q):
    txn(q, "a1", "2026-08-14", -100.00, "Shop", cur="USD", provider="endute", gbp=-76.0)
    txn(q, "m1", "2026-08-14", -102.00, "Shop", cur="USD", gbp=-77.5)
    (item,), _ = flag(q, None, None)
    for bad in ({}, {"amount": 100.0}, {"amount": 0}, {"timestamp": "yesterday"}, {"amount": -30, "amount_gbp": 1}):
        with pytest.raises(ValueError):
            service.perform(q, item, "edit", bad)
    assert q.execute("SELECT amount FROM transactions WHERE id='m1'").fetchone()[0] == -102.0


def test_snooze_hides_until_the_date_or_new_statement_rows_and_wake_is_logged(q):
    txn(q, "a1", "2026-11-20", -7.00, "Only API", provider="endute"); txn(q, "m1", "2026-11-01", -3.00, "Old row")
    flag(q, None, None)
    item = of_type(q, "missing_in_manual")
    service.perform(q, item, "snooze", {"until": "next_upload"})
    from database.review.queue import table
    with patch("database.review.queue.get_conn", return_value=q):
        assert item not in [x["id"] for x in table.list(domain="finance")]
        assert [x["id"] for x in table.list(domain="finance", snoozed="only")] == [item]
        assert table.counts()["finance"]["snoozed"] == 1
        assert service.wake_snoozed(q) == 0                                     # nothing new yet
        txn(q, "m2", "2026-11-28", -1.00, "Fresh upload")
        assert service.wake_snoozed(q) == 1 and item in [x["id"] for x in table.list(domain="finance")]
    assert [h["action"] for h in service.detail(q, item)["history"]] == ["snooze", "wake"]
    service.perform(q, item, "snooze", {"until": "2026-12-01"})
    assert service.wake_snoozed(q, today=date(2026, 12, 2)) == 1
    with pytest.raises(ValueError):
        service.perform(q, item, "snooze", {"until": "someday"})


def test_ask_later_sorts_to_the_bottom_and_severity_sorts_first(q):
    txn(q, "a1", "2026-11-02", -10.00, "Veludo Cafe", provider="endute"); txn(q, "m1", "2026-11-02", -10.20, "Veludo Cafe")     # gap 0.20
    txn(q, "a2", "2026-11-05", -50.00, "Big Shop", provider="endute"); txn(q, "m2", "2026-11-05", -51.00, "Big Shop")           # gap 1.00
    ids, _ = flag(q, None, None)
    from database.review.queue import table
    with patch("database.review.queue.get_conn", return_value=q):
        for i in ids:
            service.annotate(q, i)
        first = table.list(order="severity")
        assert [x["severity"] for x in first] == [1.0, 0.2]
        service.perform(q, first[0]["id"], "ask_later")
        assert table.list(order="severity")[-1]["id"] == first[0]["id"]


def test_explanation_is_kept_until_the_rows_change(q):
    txn(q, "a1", "2026-11-20", -7.00, "Only API", provider="endute"); txn(q, "m1", "2026-11-01", -3.00, "Old row")
    flag(q, None, None)
    item = of_type(q, "missing_in_manual")
    first = service.annotate(q, item)
    assert service.annotate(q, item) == first
    txn(q, "m2", "2026-11-28", -1.00, "Fresh upload")          # the statement now covers the date: the cause changes
    again = service.annotate(q, item)
    assert again["hash"] != first["hash"] and again["cause"]["code"] == "absent_from_statement"


def test_backfill_explains_only_items_without_one_and_close_stale_is_audited(q):
    txn(q, "a1", "2026-11-02", -10.00, "Veludo Cafe", provider="endute"); txn(q, "m1", "2026-11-02", -10.20, "Veludo Cafe")
    q.execute("INSERT INTO review_queue (domain, kind, ref_key, title, payload, created_at) VALUES "
              "('finance','txn_mismatch','amount_mismatch|a1|revolut|GBP','t', ?, '2026-12-01T00:00:00Z')",
              (json.dumps({"type": "amount_mismatch", "api": {"id": "a1", "source": "revolut", "currency": "GBP", "timestamp": "2026-11-02T10:00:00Z", "amount": -10.0},
                           "manual": {"id": "m1", "source": "revolut", "currency": "GBP", "timestamp": "2026-11-02T10:00:00Z", "amount": -10.2}}),))
    q.commit()
    assert service.backfill(q) == {"explained": 1, "failed": []} and service.backfill(q)["explained"] == 0
    from banking.reconcile import close_stale, Result
    n = close_stale(q, Result(), [{"id": "a1"}], [{"id": "m1"}])
    row = q.execute("SELECT status, resolved_by FROM review_queue").fetchone()
    assert n == 1 and tuple(row) == ("resolved", "auto")
    assert q.execute("SELECT actor, action FROM review_actions").fetchone()[:] == ("auto", "auto_resolve")


def test_legacy_routes_write_the_audit_log(q):
    txn(q, "a1", "2026-11-02", -10.00, "Veludo Cafe", provider="endute"); txn(q, "m1", "2026-11-02", -10.20, "Veludo Cafe")
    (item,), _ = flag(q, None, None)
    before = dict(q.execute("SELECT * FROM review_queue WHERE id=?", (item,)).fetchone())
    service.log_legacy(q, item, "dismiss", before, {**before, "status": "dismissed"}, "meh")
    h = service.detail(q, item)["history"][0]
    assert h["action"] == "dismiss" and h["after"]["status"] == "dismissed" and h["params"] == {"resolution": "meh"}


def test_zero_amount_rows_suggest_dismiss_with_high_confidence(q):
    txn(q, "a1", "2026-11-20", 0.0, "Card check", provider="endute"); txn(q, "m1", "2026-11-01", -3.00, "Old row")
    txn(q, "m2", "2026-11-02", 0.0, "Zero on statement")
    flag(q, None, None)
    ex = service.annotate(q, of_type(q, "missing_in_manual"))
    assert ex["cause"]["code"] == "zero_amount" and ex["suggestion"]["action"] == "dismiss" and ex["suggestion"]["confidence"] == "high"
    assert ex["severity"] == 0.0 and ex["suggestion"]["params"] == {"reason": "zero_amount"}
    item = of_type(q, "missing_in_manual")
    assert service.perform(q, item, "dismiss", ex["suggestion"]["params"])["item"]["resolution"] == "zero_amount"


def test_refresh_rewrites_changed_explanations_only(q):
    txn(q, "a1", "2026-11-20", -7.00, "Only API", provider="endute"); txn(q, "m1", "2026-11-01", -3.00, "Old row")
    flag(q, None, None)
    assert service.backfill(q)["explained"] == 0            # explained when raised
    q.execute("UPDATE review_queue SET explanation = json_set(explanation, '$.hash', 'old')"); q.commit()
    assert service.backfill(q, refresh=True)["explained"] == 2
    assert all(json.loads(r[0])["hash"] != "old" for r in q.execute("SELECT explanation FROM review_queue"))
