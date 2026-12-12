"""The Up adapter against invented JSON shaped like Up's published API."""

from datetime import date, datetime, timezone

import pytest

from bank_fixtures import UP_SAVER, UP_SPENDING, up_routes
from banking.errors import ProviderAuthError, ProviderError, RateLimited
from banking.providers.up import UpProvider
from banking.transport import FixtureTransport

WINDOW = (date(2027, 1, 10), date(2027, 1, 20))
ID = "b1000000-0000-4000-8000-{:012d}"


def _txs(provider, window=WINDOW):
    return list(provider.iter_transactions(UP_SPENDING, *window))


# --- accounts -----------------------------------------------------------------------------------------------------

def test_accounts_are_mapped(up):
    accounts = {a.external_id: a for a in up.list_accounts()}
    assert set(accounts) == {UP_SPENDING, UP_SAVER}
    spending = accounts[UP_SPENDING]
    assert (spending.institution, spending.name, spending.currency, spending.account_type) == ("Up", "Spending", "AUD", "current")
    assert accounts[UP_SAVER].account_type == "savings"
    assert spending.data_received_at is None and spending.consent_renewal_due is None and spending.status is None


# --- transactions -------------------------------------------------------------------------------------------------

def test_settled_only_and_a_window_that_reaches_back_for_late_settlement(up):
    _txs(up)
    path = f"/accounts/{UP_SPENDING}/transactions"
    first = up.transport.calls[-2]
    assert first == (path, {"page[size]": 100, "filter[status]": "SETTLED",
                            "filter[since]": "2027-01-02T00:00:00Z", "filter[until]": "2027-01-21T23:59:59Z"})


def test_the_next_link_is_followed_by_its_own_query(up):
    _txs(up)
    path, params = up.transport.calls[-1]
    assert path == f"/accounts/{UP_SPENDING}/transactions"
    assert params == {"page[after]": "WyJjdXJzb3IiXQ", "page[size]": "100", "filter[status]": "SETTLED"}


def test_held_repeated_malformed_and_out_of_window_rows_are_dropped(up):
    # held (…01), settled in window (…02, …03, …04); …03 is on both pages; …99 has no amount value; …05 settled 2 Jan
    assert [t.external_id for t in _txs(up)] == [ID.format(2), ID.format(3), ID.format(4)]


def test_card_purchase_has_a_real_time_and_local_dates(up):
    cafe = _txs(up)[0]
    assert cafe.occurred_at == datetime(2027, 1, 19, 12, 30, tzinfo=timezone.utc)       # 23:30 at +11:00
    assert cafe.transaction_date == date(2027, 1, 19) and cafe.booking_date == date(2027, 1, 20)
    assert (cafe.amount, cafe.currency, cafe.detail) == (-5.5, "AUD", "CARD_PAYMENT")
    assert (cafe.description, cafe.counterparty, cafe.merchant) == ("EXAMPLE CAFE SYDNEY AU", "Example Cafe", "Example Cafe")
    assert cafe.is_internal is None and cafe.is_interest is False


def test_a_move_between_own_accounts_is_internal(up):
    move = _txs(up)[1]
    assert (move.is_internal, move.detail, move.reference, move.merchant) == (True, "TRANSFER", "Holiday", None)
    assert move.description == "Transfer to Savings"


def test_interest_is_flagged(up):
    interest = _txs(up)[2]
    assert interest.is_interest is True and interest.amount == 0.31 and interest.detail is None


def test_the_providers_own_json_is_kept_in_raw(up):
    assert _txs(up)[0].raw["attributes"]["cardPurchaseMethod"]["method"] == "CONTACTLESS"


# --- errors -------------------------------------------------------------------------------------------------------

def _erroring(*statuses, headers=None):
    answers = list(statuses)
    sleeps = []

    def respond(params):
        status = answers.pop(0) if len(answers) > 1 else answers[0]
        if status == 200:
            return 200, {}, {"data": [], "links": {"next": None}}
        return status, headers or {}, {"errors": [{"status": str(status), "title": f"Title {status}", "detail": f"Detail {status}"}]}

    return sleeps, UpProvider(FixtureTransport({"/accounts": respond}), sleep=sleeps.append)


@pytest.mark.parametrize("status", [401, 403])
def test_auth_failures(status):
    _, p = _erroring(status)
    with pytest.raises(ProviderAuthError) as e:
        p.list_accounts()
    assert e.value.status == status and e.value.code == f"Title {status}" and f"Detail {status}" in str(e.value)


def test_one_rate_limit_is_waited_out_then_raised():
    sleeps, p = _erroring(429, 200)
    assert p.list_accounts() == [] and sleeps == [2.0]
    _, p = _erroring(429)
    with pytest.raises(RateLimited):
        p.list_accounts()


def test_server_errors_are_provider_errors():
    _, p = _erroring(503)
    with pytest.raises(ProviderError) as e:
        p.list_accounts()
    assert e.value.status == 503 and not isinstance(e.value, ProviderAuthError)


def test_a_body_that_is_not_json_still_gives_a_clear_error():
    p = UpProvider(FixtureTransport({"/accounts": lambda params: (502, {}, None)}), sleep=lambda s: None)
    with pytest.raises(ProviderError, match="HTTP 502"):
        p.list_accounts()
