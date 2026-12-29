import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

import pytest

from bank_fixtures import queue_tables
from config.schedules import SCHEDULE_CONFIGS
from database.review import digest, rules, service
from scheduled_tasks import review_digest as rd

NOW = datetime(2026, 12, 22, 6, 0, tzinfo=timezone.utc)


@pytest.fixture
def q():
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    queue_tables(db)
    return db


def add(db, domain, kind, ref, created, severity=None, status="open", snoozed=None, group="g"):
    db.execute("INSERT INTO review_queue (domain, kind, ref_key, title, status, created_at, severity, snoozed_until, group_key) "
               "VALUES (?, ?, ?, 't', ?, ?, ?, ?, ?)", (domain, kind, ref, status, created, severity, snoozed, group))
    db.commit()
    return db.execute("SELECT last_insert_rowid()").fetchone()[0]


def test_registered_and_scheduled_daily_after_the_reconcile_run():
    src = (Path(__file__).parents[1] / "app" / "deployments.py").read_text()
    assert "from scheduled_tasks.review_digest import review_digest_flow" in src and '"review-digest":' in src
    assert SCHEDULE_CONFIGS["review-digest"][0] == "55 5 * * *"                 # after reconcile-bank-accounts at 40 5
    assert SCHEDULE_CONFIGS["reconcile-bank-accounts"][0] == "40 5 * * *"


def test_daily_counts_new_open_items_by_hub_and_what_rules_handled(q):
    add(q, "finance", "txn_mismatch", "a", "2026-12-22T05:41:00Z", 5)
    add(q, "finance", "txn_mismatch", "b", "2026-12-22T05:41:00Z", 5)
    add(q, "health", "sleep_overlap", "c", "2026-12-22T05:41:00Z")
    add(q, "finance", "txn_mismatch", "old", "2026-12-20T05:41:00Z")                        # raised before the window
    add(q, "finance", "txn_mismatch", "closed", "2026-12-22T05:41:00Z", status="dismissed")   # not for the owner
    add(q, "finance", "txn_mismatch", "snoozed", "2026-12-20T05:41:00Z", snoozed="2027-01-01")
    d = digest.daily(q, 24, now=NOW)
    assert d["new"] == 3 and d["by_domain"] == {"finance": 2, "health": 1} and d["handled"] == 0
    assert d["open"] == 4                                                                    # the snoozed one is not counted
    assert d["body"] == "3 new: 2 finance, 1 health · 4 open"


def test_daily_says_nothing_when_there_is_nothing_to_say(q):
    add(q, "finance", "txn_mismatch", "old", "2026-12-10T05:41:00Z")
    d = digest.daily(q, 24, now=NOW)
    assert d["new"] == 0 and d["handled"] == 0 and d["body"] == "" and d["open"] == 1


def test_large_new_items_only_above_the_threshold_and_off_at_zero(q):
    a = add(q, "finance", "txn_mismatch", "a", "2026-12-22T05:41:00Z", 165.91)
    add(q, "finance", "txn_mismatch", "b", "2026-12-22T05:41:00Z", 49.99)
    add(q, "finance", "txn_mismatch", "c", "2026-12-21T05:41:00Z", 900)                      # raised before this run
    add(q, "finance", "txn_mismatch", "d", "2026-12-22T05:41:00Z", 80, status="dismissed")   # a rule already handled it
    add(q, "health", "sleep_overlap", "e", "2026-12-22T05:41:00Z", 500)
    big = digest.large_new(q, "2026-12-22T05:40:00Z", 50)
    assert [i["id"] for i in big] == [a] and big[0]["severity"] == 165.91
    assert digest.large_new(q, "2026-12-22T05:40:00Z", 0) == [] and digest.large_new(q, "2026-12-22T05:40:00Z", None) == []


def _run(body, **kw):
    d = {"hours": 24, "new": 3, "by_domain": {}, "handled": 1, "open": 9, "body": body, **kw}
    with mock.patch.object(rd, "build_digest", return_value=d), mock.patch.object(rd, "send_notification") as push, \
            mock.patch.object(rd, "record_flow_result"), mock.patch.object(rd, "get_run_logger"):
        return rd.review_digest_flow.fn(), push


def test_the_flow_sends_one_quiet_push_or_nothing():
    out, push = _run("")
    assert out["sent"] is False and not push.called
    out, push = _run("3 new: 3 finance · rules handled 1 · 9 open")
    assert out == {"sent": True, "new": 3, "handled": 1, "open": 9}
    kw = push.call_args.kwargs
    assert kw["body"] == "3 new: 3 finance · rules handled 1 · 9 open" and kw["time_sensitive"] is False


def test_reconcile_pushes_once_and_only_for_large_new_items():
    from scheduled_tasks import reconcile_bank_accounts as rb
    reports = [{"account_id": 1, "api_rows": 1, "manual_rows": 1, "matched": 0, "flagged": 2, "new_flags": 2}]

    def run(large):
        with mock.patch.object(rb, "reconcile_accounts", return_value=reports), mock.patch.object(rb, "get_conn"), \
                mock.patch.object(rb.digest, "large_new", return_value=large), mock.patch.object(rb, "send_notification") as push, \
                mock.patch.object(rb, "record_flow_result"), mock.patch.object(rb, "get_run_logger"), \
                mock.patch.object(rb, "check_balances", return_value=[]):
            return rb.reconcile_bank_accounts_flow.fn(), push

    out, push = run([])
    assert out["new_flags"] == 2 and out["large"] == 0 and not push.called                  # new flags alone no longer push
    out, push = run([{"id": 1, "severity": 165.91, "headline": "x"}, {"id": 2, "severity": 80, "headline": "y"}])
    assert out["large"] == 2 and push.call_count == 1
    body = push.call_args.kwargs["body"]
    assert "2 new mismatch(es)" in body and "£165.91" in body and "£80.00" in body and push.call_args.kwargs["time_sensitive"] is False
