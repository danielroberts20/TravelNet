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
from database.review import bulk, rules, service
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


# --- phase 3: groups and bulk apply ---------------------------------------------------------------------------------

def zero_group(q, n=3):
    """n zero-amount API rows (one pattern, suggested dismiss) plus one unrelated single mismatch."""
    for k in range(n):
        txn(q, f"z{k}", f"2026-11-{10 + k}", 0.0, "Card check", provider="endute")
    txn(q, "a9", "2026-11-25", -7.00, "Only API", provider="endute"); txn(q, "m9", "2026-11-01", -3.00, "Old row")
    flag(q, None, None)
    return [r[0] for r in q.execute("SELECT id FROM review_queue WHERE group_key LIKE '%zero_amount%' ORDER BY id").fetchall()]


def test_groups_list_patterns_of_two_or_more_and_count_the_singles(q):
    ids = zero_group(q)
    g = bulk.groups(q)
    assert g["singles"] >= 1 and len(g["groups"]) == 1
    [grp] = g["groups"]
    assert grp["count"] == 3 and grp["item_ids"] == ids and len(grp["examples"]) == 3
    assert grp["suggestion"]["action"] == "dismiss" and grp["suggestion"]["confidence"] == "high"
    assert grp["suggestion"]["params"] == {"reason": "zero_amount"} and grp["type"] == "missing_in_manual"
    service.perform(q, ids[0], "snooze", {"until": "1d"})                 # a snoozed item leaves the group
    assert bulk.groups(q)["groups"][0]["count"] == 2


def test_preview_changes_nothing_and_flags_what_it_would_skip(q):
    ids = zero_group(q)
    service.perform(q, ids[0], "dismiss", {"reason": "other"})            # already closed
    p = bulk.preview(q, ids, "dismiss")
    assert p["count"] == 3 and p["affected"] == 2 and p["skipped"] == 1
    assert [r["ok"] for r in p["items"]] == [False, True, True] and p["items"][0]["skip"] == "already closed"
    assert "never raised again" in p["items"][1]["will"]
    assert q.execute("SELECT count(*) FROM review_queue WHERE status = 'open'").fetchone()[0] == 4     # two singles + two group items
    other = of_type(q, "missing_in_api")                                   # its suggestion is not a dismiss: a reason is needed
    assert bulk.preview(q, [other], "dismiss")["items"][0]["skip"] == "needs a dismiss reason"
    assert bulk.preview(q, [other], "dismiss", {"reason": "other"})["items"][0]["ok"] is True


def test_bulk_apply_uses_the_suggested_params_and_shares_one_batch(q):
    ids = zero_group(q)
    out = bulk.apply(q, ids, "dismiss")
    assert [d["id"] for d in out["done"]] == ids and out["failed"] == []
    rows = q.execute("SELECT status, resolution, resolved_by FROM review_queue WHERE id IN (%s)" % ",".join("?" * 3), ids).fetchall()
    assert {tuple(r) for r in rows} == {("dismissed", "zero_amount", "manual")}
    logged = q.execute("SELECT item_id, action, batch_id FROM review_actions WHERE batch_id = ? ORDER BY id", (out["batch_id"],)).fetchall()
    assert [(r[0], r[1]) for r in logged] == [(i, "dismiss") for i in ids]


def test_one_failure_does_not_stop_the_rest_and_edit_is_refused(q):
    ids = zero_group(q)
    service.perform(q, ids[1], "dismiss", {"reason": "other"})
    out = bulk.apply(q, ids, "dismiss")
    assert [d["id"] for d in out["done"]] == [ids[0], ids[2]]
    assert out["failed"][0]["id"] == ids[1] and "closed" in out["failed"][0]["error"]
    with pytest.raises(ValueError, match="one item at a time"):
        bulk.apply(q, ids, "edit")
    with pytest.raises(ValueError, match="no items"):
        bulk.preview(q, [], "dismiss")
    with pytest.raises(ValueError, match="at most"):
        bulk.preview(q, list(range(1, 102)), "ask_later")


def test_undo_batch_restores_every_item_and_skips_those_touched_since(q):
    ids = zero_group(q)
    out = bulk.apply(q, ids, "dismiss")
    res = bulk.undo(q, out["batch_id"])
    assert res["undone"] == 3 and res["failed"] == []
    assert q.execute("SELECT count(*) FROM review_queue WHERE id IN (?, ?, ?) AND status = 'open'", ids).fetchone()[0] == 3
    again = bulk.undo(q, out["batch_id"])
    assert again["undone"] == 0
    with pytest.raises(service.NotFound):
        bulk.undo(q, "nope")
    # an item decided again after the batch cannot be undone from it; the others still are
    out = bulk.apply(q, ids, "snooze", {"until": "7d"})
    service.perform(q, ids[0], "ask_later")
    res = bulk.undo(q, out["batch_id"])
    assert res["undone"] == 2 and len(res["failed"]) == 1 and "newer action" in res["failed"][0]["error"]


def test_bulk_snooze_and_ask_later(q):
    ids = zero_group(q)
    bulk.apply(q, ids, "snooze", {"until": "1d"})
    assert bulk.groups(q)["groups"] == []
    out = bulk.apply(q, [of_type(q, "missing_in_api")], "ask_later")
    assert out["done"] and q.execute("SELECT deferred_at FROM review_queue WHERE id = ?", (out["done"][0]["id"],)).fetchone()[0]


def test_init_adds_batch_id_to_an_older_audit_table(monkeypatch):
    import sqlite3
    from database.review import actions as actions_module
    db = sqlite3.connect(":memory:")
    db.execute(actions_module._DDL.replace("        batch_id    TEXT,\n", ""))       # the phase 1 table
    monkeypatch.setattr(actions_module, "get_conn", lambda: db)
    actions_module.ReviewActionsTable().init()
    cols = {r[1] for r in db.execute("PRAGMA table_info(review_actions)")}
    assert "batch_id" in cols
    assert any(r[1] == "idx_review_actions_batch" for r in db.execute("PRAGMA index_list(review_actions)"))
    actions_module.ReviewActionsTable().init()                                       # idempotent


# --- phase 4: opt-in rules ---------------------------------------------------------------------------------------------

ZERO_KEY = "missing_in_manual|revolut|zero_amount|-"


def zero_rule(q, **over):
    spec = {"group_key": ZERO_KEY, "action": "dismiss", "params": {"reason": "zero_amount"}, **over}
    return rules.create(q, spec)


def test_a_rule_can_only_dismiss_accept_or_snooze_and_must_be_complete(q):
    with pytest.raises(ValueError, match="never edit"):
        rules.create(q, {"group_key": ZERO_KEY, "action": "edit"})
    with pytest.raises(ValueError, match="reason"):
        rules.create(q, {"group_key": ZERO_KEY, "action": "dismiss"})
    with pytest.raises(ValueError, match="group_key"):
        rules.create(q, {"action": "accept_api"})
    with pytest.raises(ValueError, match="until"):
        rules.create(q, {"group_key": ZERO_KEY, "action": "snooze", "params": {"until": "someday"}})
    made = zero_rule(q)["rule"]
    assert made["enabled"] and made["hits"] == 0 and made["condition"]["max_severity"] == rules.DEFAULT_MAX_SEVERITY
    assert made["name"] and "zero amount" in made["description"] and "dismiss" in made["description"]
    with pytest.raises(ValueError, match="already exists"):
        zero_rule(q)
    assert rules.create(q, {"group_key": ZERO_KEY, "action": "accept_api"})["rule"]["params"] == {}       # a different action is a different rule


def test_a_rule_handles_a_newly_raised_item_through_the_normal_audit_path(q):
    rule = zero_rule(q)["rule"]
    txn(q, "z0", "2026-11-10", 0.0, "Card check", provider="endute"); txn(q, "m1", "2026-11-01", -3.00, "Old row")
    flag(q, None, None)
    item = q.execute("SELECT id, status, resolution, resolved_by FROM review_queue WHERE group_key = ?", (ZERO_KEY,)).fetchone()
    assert tuple(item)[1:] == ("dismissed", "zero_amount", "rule")
    row = dict(q.execute("SELECT actor, action, note, params FROM review_actions WHERE item_id = ?", (item[0],)).fetchone())
    assert row["actor"] == "rule" and row["action"] == "dismiss" and row["note"] is None
    assert json.loads(row["params"]) == {"reason": "zero_amount", "rule_id": rule["id"]}
    got = rules.get(q, rule["id"])
    assert got["hits"] == 1 and got["last_hit_at"]


def test_rules_leave_alone_what_they_should(q):
    rule = zero_rule(q)["rule"]
    rules.update(q, rule["id"], {"enabled": False})
    txn(q, "z0", "2026-11-10", 0.0, "Card check", provider="endute"); txn(q, "m1", "2026-11-01", -3.00, "Old row")
    flag(q, None, None)
    assert q.execute("SELECT status FROM review_queue WHERE group_key = ?", (ZERO_KEY,)).fetchone()[0] == "open"     # disabled
    assert rules.get(q, rule["id"])["hits"] == 0
    # a money cap: a 7.00 missing-in-api item is left to the owner by a rule capped at 5
    key = q.execute("SELECT group_key FROM review_queue WHERE json_extract(payload, '$.type') = 'missing_in_api'").fetchone()[0]
    capped = rules.create(q, {"group_key": key, "action": "snooze", "params": {"until": "7d"}, "max_severity": 1})["rule"]
    item = of_type(q, "missing_in_api")
    assert rules.apply_rules(q, item) is None
    rules.update(q, capped["id"], {"max_severity": 500})
    assert rules.apply_rules(q, item) == capped["id"]
    assert q.execute("SELECT snoozed_until FROM review_queue WHERE id = ?", (item,)).fetchone()[0]


def test_merchant_condition_and_apply_now_and_preview(q):
    zero_group(q)
    ids = [r[0] for r in q.execute("SELECT id FROM review_queue WHERE group_key = ? ORDER BY id", (ZERO_KEY,)).fetchall()]
    spec = {"group_key": ZERO_KEY, "action": "dismiss", "params": {"reason": "zero_amount"}}
    assert rules.preview(q, spec)["would_cover"] == 3
    assert rules.preview(q, {**spec, "merchant": "Nobody"})["would_cover"] == 0
    assert rules.preview(q, {**spec, "merchant": "card check"})["would_cover"] == 3                    # case-insensitive
    made = rules.create(q, {**spec, "apply_now": False})
    assert made["applied"] == 0 and q.execute("SELECT count(*) FROM review_queue WHERE status = 'open' AND group_key = ?", (ZERO_KEY,)).fetchone()[0] == 3
    assert rules.sweep(q, made["rule"]["id"]) == 3
    assert {r[0] for r in q.execute("SELECT resolved_by FROM review_queue WHERE id IN (?, ?, ?)", ids).fetchall()} == {"rule"}
    assert rules.get(q, made["rule"]["id"])["hits"] == 3


def test_offer_after_three_decisions_by_hand_only(q):
    ids = zero_group(q, 4)
    for i in ids[:2]:
        service.perform(q, i, "dismiss", {"reason": "zero_amount"})
        assert rules.offer(q, i) is None                                      # fewer than three
    service.perform(q, ids[2], "dismiss", {"reason": "other"})                # a different reason does not count
    assert rules.offer(q, ids[2]) is None
    service.perform(q, ids[3], "dismiss", {"reason": "zero_amount"})
    o = rules.offer(q, ids[3])
    assert o["similar"] == 3 and o["action"] == "dismiss" and o["params"] == {"reason": "zero_amount"}
    assert o["group_key"] == ZERO_KEY and o["would_cover"] == 0 and o["max_severity"] == 50.0 and "zero amount" in o["description"]
    assert o["merchant"] == "card check"                                       # every one of them had the same merchant
    zero_rule(q)                                                               # once a rule exists, nothing more is offered
    assert rules.offer(q, ids[3]) is None
    service.perform(q, of_type(q, "missing_in_api"), "ask_later")
    assert rules.offer(q, of_type(q, "missing_in_api")) is None                # ask_later is never offered as a rule


def test_undone_and_rule_made_decisions_do_not_count_toward_an_offer(q):
    ids = zero_group(q, 4)
    done = [service.perform(q, i, "dismiss", {"reason": "zero_amount"})["action_id"] for i in ids[:3]]
    assert rules.offer(q, ids[2]) is not None
    service.undo(q, done[0])
    assert rules.offer(q, ids[2]) is None                                      # now only two stand
    out = bulk.apply(q, [ids[0], ids[3]], "dismiss")                          # bulk decisions count as hand decisions
    assert rules.offer(q, out["done"][0]["id"])["similar"] == 4


def test_auto_handled_log_digest_and_undoing_a_rules_work(q):
    rule = zero_rule(q, name="Zero amounts")["rule"]
    txn(q, "z0", "2026-11-10", 0.0, "Card check", provider="endute"); txn(q, "z1", "2026-11-11", 0.0, "Card check", provider="endute")
    txn(q, "m1", "2026-11-01", -3.00, "Old row")
    flag(q, None, None)
    log = rules.auto_handled(q, 7)
    assert log["total"] == 2 and all(i["source"] == "rule" and i["rule_name"] == "Zero amounts" and i["undoable"] for i in log["items"])
    d = rules.digest(q, 7)
    assert d["total"] == 2 and d["by_rule"] == {"Zero amounts": 2} and "2 × Zero amounts" in d["body"]
    first = log["items"][0]
    res = service.undo(q, first["action_id"])
    assert res["item"]["status"] == "open" and res["item"]["resolved_by"] is None
    after = rules.auto_handled(q, 7)
    assert [i["undone"] for i in after["items"] if i["action_id"] == first["action_id"]] == [True]
    assert rules.digest(q, 7)["total"] == 1
    assert rules.get(q, rule["id"])["hits"] == 2                               # the hit counter is a count of times it ran
