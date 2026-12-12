"""Akahu and Up end to end through the shared sync, plus the key handling that switches them on."""

from datetime import date
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from bank_fixtures import AKAHU_CHECKING, UP_SPENDING, account, add_account
from banking.mapping import to_row, transaction_detail
from banking.models import ProviderTransaction
from banking.registry import configured_providers
from banking.sync import discover, sync_account

TODAY = date(2027, 1, 20)


def _rows(db, table):
    return [dict(r) for r in db.execute(f"SELECT * FROM {table} ORDER BY timestamp")]


# --- Akahu through the sync ---------------------------------------------------------------------------------------

def test_akahu_discovery_adds_the_feeds_in_mode_off(db, akahu):
    assert discover(db, akahu) == (3, 3)
    rows = db.execute("SELECT provider, mode, currency FROM bank_accounts").fetchall()
    assert {(r["provider"], r["mode"], r["currency"]) for r in rows} == {("akahu", "off", "NZD")}


def test_akahu_live_rows(db, akahu):
    acc_id = add_account(db, provider="akahu", external_id=AKAHU_CHECKING, currency="NZD", institution="Example Bank NZ",
                         mode="live", bank="BNZ", source_label="bnz", start_date="2027-01-01",
                         data_received_at="2027-01-20T07:00:00Z")
    result = sync_account(db, akahu, account(db, acc_id), TODAY)
    assert (result.fetched, result.written, result.error) == (4, 4, None)
    by_id = {r["external_id"]: r for r in _rows(db, "transactions")}
    cafe = by_id["trans_cl0000000000000000000001"]
    assert cafe["id"] == "AKA-trans_cl0000000000000000000001" and cafe["provider"] == "akahu"
    assert (cafe["source"], cafe["bank"], cafe["currency"], cafe["amount"]) == ("bnz", "BNZ", "NZD", -5.5)
    assert cafe["timestamp"] == "2027-01-20T12:00:00Z"                 # no time of day: noon UTC on the NZ date
    assert (cafe["transaction_detail"], cafe["payee"], cafe["merchant"], cafe["category"]) == ("CARD_PAYMENT", "Example Cafe", "Example Cafe", None)
    salary = by_id["trans_cl0000000000000000000002"]
    assert (salary["payment_reference"], salary["payer"], salary["transaction_type"]) == ("PAY JAN WAGES", None, "CREDIT")
    assert by_id["trans_cl0000000000000000000003"]["is_interest"] == 1
    assert account(db, acc_id)["synced_through"] == "2027-01-17"


# --- Up through the sync ------------------------------------------------------------------------------------------

def test_up_shadow_rows(db, up):
    acc_id = add_account(db, provider="up", external_id=UP_SPENDING, currency="AUD", institution="Up", mode="shadow")
    result = sync_account(db, up, account(db, acc_id), TODAY)
    # no start date: the 90-day shadow backfill reaches the 2 January purchase too
    assert (result.fetched, result.written, result.error) == (4, 4, None)
    assert _rows(db, "transactions") == []
    rows = {r["external_id"]: r for r in _rows(db, "transactions_staging")}
    assert "b1000000-0000-4000-8000-000000000005" in rows
    cafe = rows["b1000000-0000-4000-8000-000000000002"]
    assert cafe["id"] == "UP-b1000000-0000-4000-8000-000000000002" and cafe["timestamp"] == "2027-01-19T12:30:00Z"
    assert (cafe["bank"], cafe["currency"], cafe["source"]) == ("Up", "AUD", f"up_{acc_id}")
    move = rows["b1000000-0000-4000-8000-000000000003"]
    assert (move["is_internal"], move["payment_reference"], move["transaction_detail"]) == (1, "Holiday", "TRANSFER")
    assert rows["b1000000-0000-4000-8000-000000000004"]["is_interest"] == 1


# --- mapping additions --------------------------------------------------------------------------------------------

def _tx(**kw):
    base = dict(external_id="e1", booking_date=date(2027, 1, 18), transaction_date=date(2027, 1, 18), amount=-1.0,
                currency="AUD", description="x")
    base.update(kw)
    return ProviderTransaction(**base)


def test_an_explicit_detail_wins_over_the_iso_code_and_the_mcc():
    assert transaction_detail(_tx(detail="ATM", bank_transaction_code="PMNT-CCRD-POSD", merchant_category_code="5411")) == "ATM"
    assert transaction_detail(_tx()) is None


def test_provider_flags_add_to_the_keyword_flags(db):
    acc = {"id": 1, "institution": "Up", "bank": "Up", "currency": "AUD"}
    row = to_row(_tx(is_internal=True, is_interest=True), acc, "up", "UP", db)
    assert (row["is_internal"], row["is_interest"]) == (1, 1)
    row = to_row(_tx(description="Interest paid"), acc, "up", "UP", db)
    assert (row["is_internal"], row["is_interest"]) == (0, 1)
    assert to_row(_tx(), acc, "up", "UP", db)["payment_reference"] is None


# --- keys switch providers on -------------------------------------------------------------------------------------

def _settings(**kw):
    base = dict(endute_api_key=None, akahu_app_token=None, akahu_user_token=None, up_api_token=None)
    base.update(kw)
    return SimpleNamespace(**base)


def test_no_keys_no_providers():
    with patch("config.settings.settings", _settings()):
        assert configured_providers() == {}


def test_akahu_needs_both_tokens():
    with patch("config.settings.settings", _settings(akahu_app_token="app_x")):
        assert "akahu" not in configured_providers()
    with patch("config.settings.settings", _settings(akahu_user_token="user_x")):
        assert "akahu" not in configured_providers()


def test_akahu_sends_both_headers_and_up_one_token():
    with patch("config.settings.settings", _settings(akahu_app_token="app_x", akahu_user_token="user_x", up_api_token="up:token")):
        providers = configured_providers()
    assert set(providers) == {"akahu", "up"}
    headers = providers["akahu"]._t._session.headers
    assert headers["Authorization"] == "Bearer user_x" and headers["X-Akahu-Id"] == "app_x"
    assert providers["up"]._t._session.headers["Authorization"] == "Bearer up:token"
    assert "X-Akahu-Id" not in providers["up"]._t._session.headers


@pytest.mark.parametrize("name,attr", [("AKAHU_APP_TOKEN", "akahu_app_token"), ("AKAHU_USER_TOKEN", "akahu_user_token"), ("UP_API_TOKEN", "up_api_token")])
def test_a_blank_token_counts_as_unset(monkeypatch, name, attr):
    from config.settings import Settings
    monkeypatch.setenv(name, "   ")
    assert getattr(Settings(), attr) is None
    monkeypatch.setenv(name, " tok ")
    assert getattr(Settings(), attr) == "tok"


def test_http_transport_extra_headers_are_set_without_leaking_into_errors():
    import requests
    from banking.errors import ProviderError
    from banking.transport import HttpTransport

    session = MagicMock()
    session.headers = {}
    session.get.side_effect = requests.ConnectionError("https://api.example/v1?x=secret")
    t = HttpTransport("https://api.example/v1", "user_secret", session=session, extra_headers={"X-Akahu-Id": "app_secret"})
    with pytest.raises(ProviderError) as e:
        t.get("/accounts")
    assert "secret" not in str(e.value) and e.value.__cause__ is None
    assert session.headers["X-Akahu-Id"] == "app_secret" and session.headers["Authorization"] == "Bearer user_secret"
