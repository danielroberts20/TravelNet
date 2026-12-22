"""Discovery and per-account sync (banking/sync.py), and the flow around it."""

import json
import logging
from datetime import date
from unittest.mock import MagicMock, patch

import pytest

from bank_fixtures import REVOLUT_GBP, account, add_account, queue_tables
from banking.errors import ProviderAuthError, ProviderError
from banking.sync import discover, fetch_window, next_synced_through, relabel_staging, sync_account, sync_provider

TODAY = date(2027, 1, 20)


def _staging(db):
    return [dict(r) for r in db.execute("SELECT * FROM transactions_staging ORDER BY timestamp")]


def _transactions(db):
    return [dict(r) for r in db.execute("SELECT * FROM transactions ORDER BY timestamp")]


# --- discovery ----------------------------------------------------------------------------------------------------

def test_discovery_adds_accounts_in_mode_off(db, endute):
    assert discover(db, endute) == (3, 3)
    rows = db.execute("SELECT external_id, mode, sandbox, currency FROM bank_accounts ORDER BY id").fetchall()
    assert [r["mode"] for r in rows] == ["off", "off", "off"]
    assert [r["sandbox"] for r in rows] == [0, 0, 1]


def test_rediscovery_refreshes_facts_but_keeps_the_owners_choices(db, endute):
    discover(db, endute)
    db.execute("""UPDATE bank_accounts SET mode = 'live', bank = 'Revolut', source_label = 'revolut',
                  start_date = '2027-01-01', name = 'stale', data_received_at = NULL WHERE external_id = ?""",
               (REVOLUT_GBP,))
    db.commit()
    assert discover(db, endute) == (3, 0)
    row = db.execute("SELECT * FROM bank_accounts WHERE external_id = ?", (REVOLUT_GBP,)).fetchone()
    assert (row["mode"], row["bank"], row["source_label"], row["start_date"]) == ("live", "Revolut", "revolut", "2027-01-01")
    assert row["name"] == "Revolut GBP" and row["data_received_at"] == "2027-01-20T08:15:00Z"
    assert row["consent_renewal_due"] == "2027-03-10T00:00:00Z"


# --- windows and synced_through -----------------------------------------------------------------------------------

@pytest.mark.parametrize("fields,expected_from", [
    ({}, date(2026, 10, 22)),                                             # shadow, no start: 90-day backfill
    ({"start_date": "2027-01-05"}, date(2027, 1, 5)),                     # first sync from the cutover
    ({"synced_through": "2027-01-15"}, date(2027, 1, 8)),                 # 7-day overlap
    ({"synced_through": "2027-01-06", "start_date": "2027-01-05"}, date(2027, 1, 5)),   # never before start
])
def test_fetch_window(fields, expected_from):
    assert fetch_window(fields, TODAY) == (expected_from, TODAY)


def test_synced_through_lags_the_providers_last_data_and_never_goes_back():
    assert next_synced_through({"data_received_at": "2027-01-18T10:00:00Z"}, TODAY) == date(2027, 1, 15)
    assert next_synced_through({}, TODAY) == date(2027, 1, 17)
    assert next_synced_through({"data_received_at": "2027-01-01T00:00:00Z", "synced_through": "2027-01-10"}, TODAY) == date(2027, 1, 10)


# --- shadow and live ----------------------------------------------------------------------------------------------

def test_shadow_writes_staging_only(db, endute):
    acc_id = add_account(db, mode="shadow", data_received_at="2027-01-20T08:15:00Z")
    result = sync_account(db, endute, account(db, acc_id), TODAY)
    assert (result.fetched, result.written, result.error) == (4, 4, None)
    assert _transactions(db) == []
    rows = _staging(db)
    assert [r["external_id"] for r in rows][0] == "aaaaaaaa-0000-4000-8000-000000000003"
    assert {r["bank_account_id"] for r in rows} == {acc_id}
    assert {r["source"] for r in rows} == {"revolut"}     # no source label yet: the bank's name
    assert account(db, acc_id)["synced_through"] == "2027-01-17"


def test_shadow_refetch_replaces_rows_instead_of_duplicating(db, endute):
    acc_id = add_account(db, mode="shadow")
    sync_account(db, endute, account(db, acc_id), TODAY)
    sync_account(db, endute, account(db, acc_id), TODAY)
    assert len(_staging(db)) == 4


def test_relabelling_moves_old_rows_and_their_review_items(db, endute):
    queue_tables(db)
    acc_id = add_account(db, mode="shadow")
    sync_account(db, endute, account(db, acc_id), TODAY)
    tx_id, currency, old = db.execute("SELECT id, currency, source FROM transactions_staging LIMIT 1").fetchone()
    db.execute("INSERT INTO review_queue (domain, kind, ref_key, title, payload, status, created_at) "
               "VALUES ('finance', 'txn_mismatch', ?, 't', ?, 'dismissed', '2026-12-01T00:00:00Z')",
               (f"missing_in_manual|{tx_id}|{old}|{currency}", json.dumps({"api": {"source": old}})))
    count = db.execute("SELECT COUNT(*) FROM transactions_staging").fetchone()[0]

    assert relabel_staging(db, account(db, acc_id), "my_label") == count
    assert [r[0] for r in db.execute("SELECT DISTINCT source FROM transactions_staging")] == ["my_label"]
    ref_key, payload = db.execute("SELECT ref_key, payload FROM review_queue").fetchone()
    assert ref_key == f"missing_in_manual|{tx_id}|my_label|{currency}"
    assert json.loads(payload)["api"]["source"] == "my_label"


def test_live_writes_transactions_from_the_start_date_only(db, endute):
    acc_id = add_account(db, mode="live", bank="Revolut", source_label="revolut", start_date="2027-01-01")
    result = sync_account(db, endute, account(db, acc_id), TODAY)
    # the pocket move happened on 2026-12-31 (value date): before the cutover, so the upload owns it
    assert (result.fetched, result.before_start, result.written) == (4, 1, 3)
    rows = _transactions(db)
    assert [r["id"] for r in rows] == ["END-aaaaaaaa-0000-4000-8000-000000000004",
                                       "END-aaaaaaaa-0000-4000-8000-000000000002",
                                       "END-aaaaaaaa-0000-4000-8000-000000000001"]
    assert {r["source"] for r in rows} == {"revolut"} and {r["provider"] for r in rows} == {"endute"}
    assert rows[0]["is_interest"] == 1
    assert _staging(db) == []


def test_live_resync_over_the_overlap_adds_nothing(db, endute):
    acc_id = add_account(db, mode="live", bank="Revolut", source_label="revolut", start_date="2027-01-01")
    sync_account(db, endute, account(db, acc_id), TODAY)
    again = sync_account(db, endute, account(db, acc_id), TODAY)
    assert again.written == 0 and len(_transactions(db)) == 3


def test_live_without_its_settings_is_refused_and_recorded(db, endute):
    acc_id = add_account(db, mode="live", bank="Revolut")
    result = sync_account(db, endute, account(db, acc_id), TODAY)
    assert "source_label is not set" in result.error and "start_date is not set" in result.error
    assert result.newly_failing is True
    assert endute.transport.calls == [] and _transactions(db) == []
    assert account(db, acc_id)["last_error"].startswith("live account not configured")


def test_off_accounts_are_not_fetched(db, endute):
    acc_id = add_account(db, mode="off")
    assert sync_account(db, endute, account(db, acc_id), TODAY).fetched == 0
    assert endute.transport.calls == []


def test_a_failure_mid_account_writes_nothing_and_is_recorded(db):
    def boom(*a, **k):
        yield from ()
        raise ProviderError("Endute: server_error: try later")

    provider = MagicMock(name="provider")
    provider.name, provider.id_prefix = "endute", "END"
    provider.iter_transactions.side_effect = boom
    acc_id = add_account(db, mode="live", bank="Revolut", source_label="revolut", start_date="2027-01-01",
                         synced_through="2027-01-10")
    result = sync_account(db, provider, account(db, acc_id), TODAY)
    assert result.error == "Endute: server_error: try later" and result.newly_failing
    acc = account(db, acc_id)
    assert acc["synced_through"] == "2027-01-10"          # unchanged: nothing new is assumed in
    assert acc["last_error"] == "Endute: server_error: try later"


def test_a_second_failure_is_not_newly_failing_and_success_clears_the_error(db, endute):
    acc_id = add_account(db, mode="shadow", last_error="earlier failure")
    result = sync_account(db, endute, account(db, acc_id), TODAY)
    assert result.error is None and account(db, acc_id)["last_error"] is None

    db.execute("UPDATE bank_accounts SET mode = 'live', bank = NULL WHERE id = ?", (acc_id,))
    db.commit()
    first = sync_account(db, endute, account(db, acc_id), TODAY)
    second = sync_account(db, endute, account(db, acc_id), TODAY)
    assert first.newly_failing is True and second.newly_failing is False


# --- a whole provider ---------------------------------------------------------------------------------------------

def test_sync_provider_discovers_then_syncs_active_accounts(db, endute):
    discover(db, endute)
    db.execute("UPDATE bank_accounts SET mode = 'shadow' WHERE external_id = ?", (REVOLUT_GBP,))
    db.commit()
    result = sync_provider(db, endute, TODAY)
    assert (result.accounts_seen, result.accounts_new, result.error) == (3, 0, None)
    assert [a.written for a in result.accounts] == [4]


def test_an_auth_failure_stops_the_provider_and_marks_every_active_account(db):
    provider = MagicMock(name="provider")
    provider.name, provider.id_prefix = "endute", "END"
    provider.list_accounts.return_value = []
    provider.iter_transactions.side_effect = ProviderAuthError("Endute: invalid_api_key: bad key")
    a = add_account(db, mode="shadow")
    b = add_account(db, mode="shadow", external_id="other")
    result = sync_provider(db, provider, TODAY)
    assert result.error == "Endute: invalid_api_key: bad key"
    assert provider.iter_transactions.call_count == 1
    assert [x.newly_failing for x in result.accounts] == [True, True]
    assert account(db, a)["last_error"] == account(db, b)["last_error"] == "Endute: invalid_api_key: bad key"


def test_a_discovery_failure_marks_active_accounts(db):
    provider = MagicMock(name="provider")
    provider.name = "endute"
    provider.list_accounts.side_effect = ProviderAuthError("Endute: subscription_lapsed: renew")
    a = add_account(db, mode="live", bank="Revolut", source_label="revolut", start_date="2027-01-01")
    add_account(db, mode="off", external_id="ignored")
    result = sync_provider(db, provider, TODAY)
    assert result.error and [x.account_id for x in result.accounts] == [a]


# --- the flow -----------------------------------------------------------------------------------------------------

def _run_flow(providers, db):
    import scheduled_tasks.sync_bank_accounts as flow_module

    with patch.object(flow_module, "configured_providers", return_value=providers), \
         patch.object(flow_module, "get_conn", return_value=db), \
         patch.object(flow_module, "get_run_logger", return_value=logging.getLogger("test")), \
         patch.object(flow_module, "record_flow_result") as recorded, \
         patch.object(flow_module, "send_notification") as push, \
         patch.object(flow_module, "sync_one_provider", flow_module.sync_one_provider.fn):
        result = flow_module.sync_bank_accounts_flow.fn()
    return result, recorded, push


class _ClosableConn:
    """sqlite3.Connection.close cannot be replaced; wrap the in-memory connection so the flow's close() is a no-op."""

    def __init__(self, conn):
        self._c = conn

    def close(self):
        pass

    def __getattr__(self, name):
        return getattr(self._c, name)

    def __enter__(self):
        return self._c.__enter__()

    def __exit__(self, *exc):
        return self._c.__exit__(*exc)


def test_flow_with_no_provider_does_nothing(db):
    result, recorded, push = _run_flow({}, _ClosableConn(db))
    assert result["providers"] == 0
    recorded.assert_called_once()
    push.assert_not_called()


def test_flow_pushes_once_when_an_account_starts_failing(db, endute):
    discover(db, endute)
    db.execute("UPDATE bank_accounts SET mode = 'live' WHERE external_id = ?", (REVOLUT_GBP,))
    db.commit()
    conn = _ClosableConn(db)
    result, _, push = _run_flow({"endute": endute}, conn)
    assert result["accounts_failing"] == 1
    push.assert_called_once()
    assert "live account not configured" in push.call_args.kwargs["body"]
    _, _, push_again = _run_flow({"endute": endute}, conn)
    push_again.assert_not_called()


def test_flow_reports_rows_written(db, endute):
    discover(db, endute)
    db.execute("UPDATE bank_accounts SET mode = 'shadow' WHERE external_id = ?", (REVOLUT_GBP,))
    db.commit()
    result, _, push = _run_flow({"endute": endute}, _ClosableConn(db))
    assert (result["accounts_synced"], result["rows_written"], result["accounts_failing"]) == (1, 4, 0)
    push.assert_not_called()
