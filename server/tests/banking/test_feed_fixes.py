"""The fixes made before the bank feeds go live: own transfers, times in ids, quiet accounts, balance checks."""

from datetime import date, datetime, timezone
from unittest.mock import patch

import pytest

from bank_fixtures import REVOLUT_GBP, account, add_account
from banking import balances
from banking.mapping import day_of, flags, time_in_id, to_row
from banking.models import ProviderBalance, ProviderTransaction
from banking.sync import next_synced_through, sync_account
from database.banking import balance_checks
from database.banking.accounts import feed_owned_sources
from database.transaction.ingest import util
from database.transaction.own_transfers import mark_pairs

REVOLUT = {"id": 7, "institution": "Revolut", "bank": "Revolut", "source_label": "revolut", "currency": "GBP"}
WISE = {"id": 8, "institution": "Wise", "bank": "Wise", "source_label": "900001_AUD", "currency": "AUD"}
MOMENT = datetime(2027, 1, 16, 3, 33, 5, tzinfo=timezone.utc)      # still 15 January in New York


def tx(**kw):
    base = dict(external_id="e1", booking_date=date(2027, 1, 18), transaction_date=date(2027, 1, 16), amount=-12.34,
                currency="GBP", description="Example Market Ltd", raw={})
    base.update(kw)
    return ProviderTransaction(**base)


def revolut_id(moment):
    return f"{int(moment.timestamp()):08x}-728f-a025-a111-000000000001"


# --- own transfers ------------------------------------------------------------------------------------------------

def test_a_revolut_exchange_is_internal_by_its_type():
    assert flags(tx(description="Example exchange", provider_code="EXCHANGE"), REVOLUT) == (1, 0)
    assert flags(tx(provider_code="CARD_PAYMENT"), REVOLUT) == (0, 0)


def test_money_from_the_owner_is_internal_when_only_the_payer_says_so(db):
    with patch.object(util, "SELF_NAMES", ["alex example"]):
        assert to_row(tx(amount=60.0, description="Savings payment", counterparty="ALEX EXAMPLE"), WISE, "endute", "END", db)["is_internal"] == 1
        assert to_row(tx(amount=60.0, description="Tickets", counterparty="Sam Sample"), WISE, "endute", "END", db)["is_internal"] == 0


@pytest.mark.parametrize("description, own", [
    ("REVOLUT ACCOUNT REVOLUT VIA MOBILE - PYMT FP 01/01/27", True),
    ("Wise Account Natwest DR VIA MOBILE - PYMT FP 01/01/27", True),
    ("SAVINGS", True),
    ("Card transaction of 100.00 USD issued by Revolut**0000* London", True),
    ("Apple Pay top-up by *0000", True),
    ("Wise Account      Natwest DR        VIA MOBILE - PYMT FP 01/01/27", True),     # as the bank feed pads it
    ("From A/C 00000000 Savings           Via Mobile Xfer", True),
    ("SAVINGS BOOKSHOP LEEDS", False),
    ("Card transaction of 9.00 USD issued by Example Cafe", False),
    ("Transfer to SAM SAMPLE", False),
    (None, False),
])
def test_own_transfer_descriptions(description, own):
    assert util.is_own_transfer(description) is own


def test_a_broken_pattern_is_skipped():
    with patch.object(util, "OWN_TRANSFER_PATTERNS", ["(", "^savings$"]):
        assert util.is_own_transfer("Savings") is True


def test_a_name_the_feed_pads_or_cuts_is_still_the_owner():
    with patch.object(util, "SELF_NAMES", ["alex james example", "alex james exam"]):
        assert util.maybe_mark_internal({"description": "ALEX  JAMES   EXAMPLE", "is_internal": 0})["is_internal"] == 1
        assert util.maybe_mark_internal({"description": "ALEX JAMES EXAMALEX JAMES EXAMFP 1", "is_internal": 0})["is_internal"] == 1


def ledger(db, tx_id, source, amount, day, description, internal=0, currency="AUD", state="COMPLETED"):
    db.execute("INSERT INTO transactions (id, source, bank, timestamp, amount, currency, description, is_internal, state, raw) "
               "VALUES (?, ?, 'Bank', ?, ?, ?, ?, ?, ?, '{}')",
               (tx_id, source, f"2027-01-{day:02d}T12:00:00Z", amount, currency, description, internal, state))


def internal(db):
    return {r[0] for r in db.execute("SELECT id FROM transactions WHERE is_internal = 1 AND amount < 0")}


def test_an_unnamed_transfer_is_own_only_when_the_money_arrives(db):
    ledger(db, "out1", "commbank", -35, 4, "Transfer to other Bank NetBank")
    ledger(db, "in1", "900001_AUD", 35, 5, "Received money", internal=1)
    ledger(db, "out2", "commbank", -35, 6, "Transfer to other Bank NetBank")      # the only arrival is already used
    ledger(db, "out3", "commbank", -80, 6, "Transfer to other Bank NetBank")      # paid to someone else
    ledger(db, "in3", "900001_AUD", 80, 6, "Received money from Sam Sample")
    ledger(db, "out4", "commbank", -50, 6, "Transfer to SAM SAMPLE")              # names someone
    ledger(db, "in4", "900001_AUD", 50, 6, "Received money", internal=1)
    ledger(db, "out5", "commbank", -20, 1, "Transfer to other Bank NetBank")      # too far apart
    ledger(db, "in5", "900001_AUD", 20, 9, "Received money", internal=1)
    assert mark_pairs(db) == ["2027-01-04T12:00:00Z"]
    assert internal(db) == {"out1"}
    assert mark_pairs(db) == [] and internal(db) == {"out1"}                       # nothing more the second time


def test_a_holiday_transfer_waits_for_its_own_arrival(db):
    """Sent on the 5th, arrived on the 9th. The same amount sent on the 12th must not take that earlier arrival."""
    ledger(db, "holiday", "commbank", -35, 5, "Transfer to other Bank NetBank")
    ledger(db, "next", "commbank", -35, 12, "Transfer to other Bank NetBank")
    ledger(db, "in1", "900001_AUD", 35, 9, "Savings payment", internal=1)
    mark_pairs(db)
    assert internal(db) - {"in1"} == {"holiday"}


# --- times in ids -------------------------------------------------------------------------------------------------

def test_the_time_is_read_from_revolut_and_wise_card_ids():
    assert time_in_id(tx(upstream_id=revolut_id(MOMENT)), REVOLUT) == MOMENT
    ms = int(MOMENT.timestamp() * 1000) + 720
    assert time_in_id(tx(upstream_id=f"900001.CARD-1234567.{ms}"), WISE) == MOMENT
    assert time_in_id(tx(upstream_id=f"900001.FEE-CARD-1234567.{ms}"), WISE) == MOMENT


@pytest.mark.parametrize("upstream, acct", [
    (None, REVOLUT), ("bank-ref-1", REVOLUT), ("900001.TRANSFER-2323170946", WISE), (revolut_id(MOMENT), WISE),
    (revolut_id(datetime(2026, 6, 1, tzinfo=timezone.utc)), REVOLUT),              # nowhere near the bank's dates
    (revolut_id(datetime(2027, 2, 1, tzinfo=timezone.utc)), REVOLUT),
])
def test_ids_without_a_believable_time_give_none(upstream, acct):
    assert time_in_id(tx(upstream_id=upstream), acct) is None


def test_the_row_carries_the_real_time_and_noon_stays_the_fallback(db):
    assert to_row(tx(upstream_id=revolut_id(MOMENT)), REVOLUT, "endute", "END", db)["timestamp"] == "2027-01-16T03:33:05Z"
    assert to_row(tx(upstream_id="x"), REVOLUT, "endute", "END", db)["timestamp"] == "2027-01-16T12:00:00Z"


def test_the_start_date_uses_the_real_day():
    late = datetime(2026, 12, 31, 23, 50, tzinfo=timezone.utc)
    t = tx(transaction_date=date(2027, 1, 1), booking_date=date(2027, 1, 2), upstream_id=revolut_id(late))
    assert day_of(t, REVOLUT) == date(2026, 12, 31)       # the uploads own it, as their cutover also says


# --- quiet accounts -----------------------------------------------------------------------------------------------

def test_a_quiet_account_is_complete_up_to_its_balance_check():
    quiet = {"data_received_at": "2027-01-02T00:00:00Z", "synced_through": None}
    today = date(2027, 1, 20)
    assert next_synced_through(quiet, today) == date(2026, 12, 30)
    assert next_synced_through(quiet, today, date(2027, 1, 20)) == date(2027, 1, 17)
    assert next_synced_through({**quiet, "data_received_at": "2027-01-19T00:00:00Z"}, today, date(2027, 1, 5)) == date(2027, 1, 16)


def test_a_failed_balance_request_does_not_fail_the_sync(db, endute):
    acct = account(db, add_account(db, mode="shadow"))
    result = sync_account(db, endute, acct, date(2027, 1, 20))      # the fixture transport has no balances route
    assert result.error is None and result.written > 0


# --- balance checks -----------------------------------------------------------------------------------------------

class Bank:
    name = "endute"

    def __init__(self, amount, pending=0.0):
        self.amount, self.pending = amount, pending

    def balance(self, _id):
        return None if self.amount is None else ProviderBalance(self.amount, "AUD")

    def pending_total(self, _id, _from, _to):
        return self.pending


@pytest.fixture
def live(db):
    db.execute(balance_checks._DDL)
    account_id = add_account(db, mode="live", source_label="900001_AUD", bank="Wise", currency="AUD", start_date="2027-01-01")
    db.execute("INSERT INTO transactions (id, source, bank, timestamp, amount, currency, raw, provider) "
               "VALUES ('END-1', '900001_AUD', 'Wise', '2027-01-02T00:00:00Z', -40, 'AUD', '{}', 'endute')")
    ledger(db, "old", "900001_AUD", -500, 1, "From a statement")       # not the feed's row: left out of the sum
    db.commit()
    return account_id


def run(db, bank):
    [c] = balances.check_provider(db, bank, date(2027, 1, 20))
    return c.status, c.difference, c.alert


def test_a_difference_is_reported_once_after_two_checks(db, live):
    assert run(db, Bank(60)) == ("baseline", 0.0, False)
    assert run(db, Bank(48, pending=-12)) == ("ok", 0.0, False)         # a pending payment explains it
    assert run(db, Bank(55)) == ("waiting", -5.0, False)
    assert run(db, Bank(55)) == ("wrong", -5.0, True)
    assert run(db, Bank(55)) == ("wrong", -5.0, False)                  # told once
    assert run(db, Bank(50)) == ("waiting", -10.0, False)               # a new difference starts again
    assert run(db, Bank(50)) == ("wrong", -10.0, True)
    assert run(db, Bank(60)) == ("ok", 0.0, False)


def test_rebase_accepts_a_difference_and_a_new_mode_starts_again(db, live):
    run(db, Bank(60)), run(db, Bank(55))
    assert balances.rebase(db, live) is True
    assert run(db, Bank(55)) == ("ok", 0.0, False)
    db.execute("UPDATE bank_accounts SET mode = 'shadow' WHERE id = ?", (live,))
    assert run(db, Bank(55))[0] == "baseline"
    assert balances.rebase(db, 999) is False


def test_no_balance_means_no_check(db, live):
    assert balances.check_provider(db, Bank(None), date(2027, 1, 20)) == []


def test_the_alert_says_which_way(db, live):
    run(db, Bank(60)), run(db, Bank(55))
    checks = balances.check_provider(db, Bank(55), date(2027, 1, 20))
    assert balances.alert_text(checks) == "Revolut GBP: the bank shows 5.00 AUD less than our records"
    assert balances.alert_text([]) is None


def test_endute_balance_and_pending(endute):
    routes = endute.transport.routes if hasattr(endute.transport, "routes") else endute.transport._routes
    routes[f"/accounts/{REVOLUT_GBP}/balances"] = {"balance": "12.3400", "currency": "gbp", "fetched_at": "2027-01-20T06:00:00Z"}
    b = endute.balance(REVOLUT_GBP)
    assert (b.amount, b.currency, b.checked_at.date()) == (12.34, "GBP", date(2027, 1, 20))
    assert endute.pending_total(REVOLUT_GBP, date(2027, 1, 1), date(2027, 1, 20)) == -4.5
    assert all(params["include_pending"] == "true" for _path, params in endute.transport.calls[-2:])     # Endute hides them otherwise
    assert not any(t.pending for t in endute.iter_transactions(REVOLUT_GBP, date(2027, 1, 1), date(2027, 1, 20)))
    assert "include_pending" not in endute.transport.calls[-1][1]


# --- upload warnings ----------------------------------------------------------------------------------------------

def test_a_bank_needs_no_uploads_once_all_its_accounts_are_live(db):
    add_account(db, external_id="a", mode="live", coverage_source="revolut")
    b = add_account(db, external_id="b", mode="shadow", coverage_source="revolut")
    add_account(db, external_id="c", mode="shadow", institution="Wise")
    assert feed_owned_sources(db) == set()
    db.execute("UPDATE bank_accounts SET mode = 'live' WHERE id = ?", (b,))
    assert feed_owned_sources(db) == {"revolut"}


def test_saved_statements_stop_going_stale_once_the_feed_is_live(tmp_path):
    import os

    from metadata import backups
    old = tmp_path / "2026-01-01_00-00-00.csv"
    old.write_text("x")
    os.utime(old, (0, 0))
    assert backups._statements(tmp_path, "*.csv", 35, "revolut", set())["stale"] is True
    info = backups._statements(tmp_path, "*.csv", 35, "revolut", {"revolut"})
    assert info["stale"] is False and info["bank_feed"] is True
    assert backups._statements(tmp_path, "*.pdf", 35, "commbank", {"commbank"}) is None


@pytest.mark.parametrize("owned, expected", [
    (set(), "Revolut, Wise, CommBank"), ({"revolut", "wise"}, "CommBank"), ({"revolut", "wise", "commbank"}, None)])
def test_the_monthly_reminder_names_only_the_banks_still_uploaded(owned, expected):
    from unittest.mock import MagicMock

    from scheduled_tasks import send_transaction_reminder as r
    with patch.object(r, "get_conn", MagicMock()), patch.object(r, "feed_owned_sources", return_value=owned), \
         patch.object(r, "get_run_logger"), patch.object(r, "send_notification", return_value={}) as push:
        r.send_transaction_reminder_task.fn()
    if expected is None:
        push.assert_not_called()
    else:
        assert push.call_args.kwargs["body"].endswith(": " + expected)


@pytest.mark.parametrize("mode, refreshed", [("live", True), ("shadow", False)])
def test_a_webhook_sync_of_a_live_account_recalculates_spend(db, mode, refreshed):
    from types import SimpleNamespace

    from banking import webhook, webhook_router
    from scheduled_tasks import refresh_spend
    add_account(db, mode=mode, source_label="revolut", bank="Revolut", start_date="2027-01-01")
    keep_open = SimpleNamespace(execute=db.execute, commit=db.commit, close=lambda: None)
    with patch("banking.registry.configured_providers", return_value={"endute": object()}), \
         patch("database.connection.get_conn", return_value=keep_open), patch.object(webhook, "debounced", return_value=False), \
         patch("banking.sync.sync_account", return_value=SimpleNamespace(written=2)), \
         patch.object(refresh_spend, "mark", return_value=41), patch.object(refresh_spend, "refresh") as refresh:
        webhook_router._sync_endute_account(REVOLUT_GBP)
    assert refresh.called is refreshed
    if refreshed:
        refresh.assert_called_once_with(41)


def test_marking_old_rows_can_be_undone(db, tmp_path):
    from contextlib import nullcontext

    from database.migrations import mark_own_transfers as m
    db.execute("CREATE TABLE daily_summary (date TEXT, utc_start TEXT, utc_end TEXT)")
    db.execute("INSERT INTO daily_summary VALUES ('2027-01-04', '2027-01-04T00:00:00Z', '2027-01-05T00:00:00Z')")
    ledger(db, "own", "natwest", -60, 4, "SAVINGS", currency="GBP")
    ledger(db, "shop", "natwest", -9, 4, "EXAMPLE CAFE", currency="GBP")
    ledger(db, "top", "900001_GBP", 60, 4, "Topped up account", currency="GBP")
    days = []
    with patch.object(m, "get_conn", side_effect=lambda **kw: nullcontext(db)), patch.object(m, "DATA_DIR", tmp_path), \
         patch.object(m.TRANSACTIONS_DOMAIN.__class__, "upsert_for_date", lambda self, d: days.append(d)):
        m.main([])
        assert internal(db) == set()                    # a dry run writes nothing
        m.main(["--apply"])
        assert internal(db) == {"own"} and days == ["2027-01-04"]
        assert db.execute("SELECT is_internal FROM transactions WHERE id = 'top'").fetchone()[0] == 0
        [saved] = tmp_path.glob("own_transfers_marked_*.json")
        m.main(["--undo", str(saved)])
        assert internal(db) == set()
