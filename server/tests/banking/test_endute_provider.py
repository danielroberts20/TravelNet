"""The Endute Connect adapter against invented JSON shaped like Endute's published OpenAPI schema."""

from datetime import date, datetime, timezone

import pytest

from bank_fixtures import REVOLUT_GBP, endute_routes
from banking.errors import ProviderAuthError, ProviderError, RateLimited, SubscriptionLapsed
from banking.providers.endute import EnduteProvider, transaction_date
from banking.transport import FixtureTransport


def _txs(provider):
    return list(provider.iter_transactions(REVOLUT_GBP, date(2027, 1, 1), date(2027, 1, 20)))


# --- accounts -----------------------------------------------------------------------------------------------------

def test_accounts_are_mapped(endute):
    accounts = {a.external_id: a for a in endute.list_accounts()}
    assert len(accounts) == 3
    gbp = accounts[REVOLUT_GBP]
    assert (gbp.institution, gbp.currency, gbp.account_type, gbp.status, gbp.sandbox) == ("Revolut", "GBP", "current", "enabled", False)
    assert gbp.data_received_at == datetime(2027, 1, 20, 8, 15, tzinfo=timezone.utc)
    assert gbp.consent_renewal_due == datetime(2027, 3, 10, tzinfo=timezone.utc)


def test_account_currency_is_upper_cased_and_nulls_are_kept(endute):
    wise = next(a for a in endute.list_accounts() if a.institution == "Wise")
    assert wise.currency == "USD"
    assert wise.status is None and wise.account_type is None and wise.consent_renewal_due is None


def test_sandbox_accounts_are_marked(endute):
    assert [a.sandbox for a in endute.list_accounts()] == [False, False, True]


# --- transactions -------------------------------------------------------------------------------------------------

def test_follows_the_cursor_and_sends_the_date_window(endute):
    _txs(endute)
    path = f"/accounts/{REVOLUT_GBP}/transactions"
    assert endute.transport.calls == [
        (path, {"from": "2027-01-01", "to": "2027-01-20"}),
        (path, {"from": "2027-01-01", "to": "2027-01-20", "cursor": "cD0yMDI3"}),
    ]


def test_pending_rows_are_dropped_and_a_repeated_boundary_row_appears_once(endute):
    ids = [t.external_id for t in _txs(endute)]
    assert ids == [
        "aaaaaaaa-0000-4000-8000-000000000001",
        "aaaaaaaa-0000-4000-8000-000000000002",   # on both pages: kept once
        "aaaaaaaa-0000-4000-8000-000000000003",
        "aaaaaaaa-0000-4000-8000-000000000004",
    ]


def test_transaction_fields(endute):
    tx = _txs(endute)[0]
    assert tx.amount == -12.34 and tx.currency == "GBP"
    assert tx.booking_date == date(2027, 1, 18)
    assert tx.transaction_date == date(2027, 1, 16)     # the value date: the card purchase day
    assert tx.merchant == "Example Market" and tx.counterparty == "Example Market"
    assert tx.merchant_category_code == "5411" and tx.bank_transaction_code == "PMNT-CCRD-POSD"
    assert tx.occurred_at is None                         # Endute gives dates only
    assert tx.raw["upstream_transaction_id"] == "bank-ref-1"


@pytest.mark.parametrize("booking,value,expected", [
    (date(2027, 1, 18), date(2027, 1, 16), date(2027, 1, 16)),   # value a little before booking: value
    (date(2027, 1, 18), date(2027, 1, 18), date(2027, 1, 18)),
    (date(2027, 1, 18), date(2027, 1, 20), date(2027, 1, 18)),   # value after booking: booking
    (date(2027, 1, 18), date(2027, 1, 1), date(2027, 1, 18)),    # implausibly early: booking
    (date(2027, 1, 18), None, date(2027, 1, 18)),
])
def test_transaction_date_rule(booking, value, expected):
    assert transaction_date(booking, value) == expected


def test_a_malformed_row_is_skipped_not_fatal():
    body = {"next": None, "results": [
        {"id": "x1", "booking_date": "not-a-date", "amount": "1.00", "currency": "GBP"},
        {"id": "x2", "booking_date": "2027-01-02", "value_date": "2027-01-02", "amount": "-1.00", "currency": "GBP",
         "description": "ok", "enrichment": None, "pending": False},
    ]}
    p = EnduteProvider(FixtureTransport({"/accounts/a/transactions": body}))
    assert [t.external_id for t in p.iter_transactions("a", date(2027, 1, 1), date(2027, 1, 3))] == ["x2"]


# --- errors -------------------------------------------------------------------------------------------------------

def _erroring(status, code, headers=None, then=None):
    calls = []

    def route(params):
        calls.append(params)
        if then is not None and len(calls) > 1:
            return 200, {}, then
        return status, headers or {}, {"error": {"code": code, "message": f"{code} message"}}

    return calls, EnduteProvider(FixtureTransport({"/accounts": route}), sleep=lambda s: calls.append(("slept", s)))


def test_bad_key_is_an_auth_error():
    _, p = _erroring(401, "invalid_api_key")
    with pytest.raises(ProviderAuthError) as e:
        p.list_accounts()
    assert e.value.code == "invalid_api_key" and not isinstance(e.value, SubscriptionLapsed)


def test_lapsed_subscription_is_its_own_error():
    _, p = _erroring(403, "subscription_lapsed")
    with pytest.raises(SubscriptionLapsed):
        p.list_accounts()


def test_rate_limit_waits_once_then_retries():
    calls, p = _erroring(429, "throttled", headers={"Retry-After": "42"}, then=[])
    assert p.list_accounts() == []
    assert ("slept", 42.0) in calls


def test_a_long_rate_limit_is_raised_not_waited():
    _, p = _erroring(429, "throttled", headers={"Retry-After": "3600"})
    with pytest.raises(RateLimited) as e:
        p.list_accounts()
    assert e.value.retry_after == 3600


def test_other_errors_carry_the_code():
    _, p = _erroring(404, "not_found")
    with pytest.raises(ProviderError) as e:
        p.list_accounts()
    assert e.value.code == "not_found" and e.value.status == 404


def test_http_transport_hides_the_token_on_network_errors():
    import requests
    from unittest.mock import MagicMock
    from banking.transport import HttpTransport

    session = MagicMock()
    session.headers = {}
    session.get.side_effect = requests.ConnectionError("https://api.example/v1?token=secret")
    t = HttpTransport("https://api.example/v1", "edk_secret", session=session)
    with pytest.raises(ProviderError) as e:
        t.get("/accounts")
    assert "secret" not in str(e.value) and e.value.__cause__ is None
    assert session.headers["Authorization"] == "Bearer edk_secret"


def test_routes_helper_serves_both_pages():
    routes = endute_routes()
    assert routes["/accounts"][0]["id"]
