"""The Akahu adapter against invented JSON shaped like Akahu's published models."""

from datetime import date, datetime, timezone

import pytest

from bank_fixtures import AKAHU_CHECKING, akahu_routes
from banking.errors import ProviderAuthError, ProviderError, RateLimited
from banking.providers.akahu import AkahuProvider
from banking.transport import FixtureTransport

WINDOW = (date(2027, 1, 1), date(2027, 1, 20))


def _txs(provider, window=WINDOW):
    return list(provider.iter_transactions(AKAHU_CHECKING, *window))


# --- accounts -----------------------------------------------------------------------------------------------------

def test_only_accounts_with_a_transaction_feed_are_listed(akahu):
    ids = [a.external_id for a in akahu.list_accounts()]
    assert "acc_cl0000000000000000000003" not in ids       # KiwiSaver: attributes is empty
    assert len(ids) == 3


def test_account_fields(akahu):
    acc = {a.external_id: a for a in akahu.list_accounts()}[AKAHU_CHECKING]
    assert (acc.institution, acc.name, acc.currency, acc.account_type, acc.status) == ("Example Bank NZ", "Everyday", "NZD", "current", "ACTIVE")
    assert acc.data_received_at == datetime(2027, 1, 20, 7, 0, tzinfo=timezone.utc)
    assert acc.consent_renewal_due is None and acc.sandbox is False


def test_missing_refresh_time_and_inactive_status_are_kept_as_they_are(akahu):
    savings = {a.external_id: a for a in akahu.list_accounts()}["acc_cl0000000000000000000002"]
    assert savings.data_received_at is None and savings.status == "INACTIVE" and savings.account_type == "savings"


def test_demo_bank_is_a_sandbox_account_and_currency_is_upper_cased(akahu):
    demo = {a.external_id: a for a in akahu.list_accounts()}["acc_cl0000000000000000000004"]
    assert demo.sandbox is True and demo.currency == "NZD"


# --- transactions -------------------------------------------------------------------------------------------------

def test_window_is_sent_in_new_zealand_time_and_repeated_on_every_page(akahu):
    _txs(akahu, (date(2027, 1, 10), date(2027, 1, 20)))
    path = f"/accounts/{AKAHU_CHECKING}/transactions"
    window = {"start": "2027-01-09T23:59:59.999+13:00", "end": "2027-01-20T23:59:59.999+13:00"}
    assert akahu.transport.calls[-2:] == [(path, window), (path, {**window, "cursor": "cur_page2"})]


def test_pending_endpoints_are_never_called(akahu):
    _txs(akahu)
    assert not any("pending" in path for path, _ in akahu.transport.calls)


def test_a_repeated_row_and_a_row_without_an_amount_are_dropped(akahu):
    ids = [t.external_id for t in _txs(akahu)]
    assert ids == ["trans_cl0000000000000000000001", "trans_cl0000000000000000000002",
                   "trans_cl0000000000000000000003", "trans_cl0000000000000000000004"]


def test_midnight_new_zealand_time_is_that_days_date_not_the_day_before(akahu):
    # 2027-01-19T11:00:00Z is 00:00 on 20 January in Auckland (UTC+13 in summer)
    assert [t.transaction_date for t in _txs(akahu)] == [date(2027, 1, 20), date(2027, 1, 18), date(2027, 1, 15), date(2027, 1, 10)]
    assert all(t.booking_date == t.transaction_date and t.occurred_at is None for t in _txs(akahu))


def test_transaction_fields(akahu):
    cafe, salary, interest, power = _txs(akahu)
    assert (cafe.amount, cafe.currency, cafe.description, cafe.merchant, cafe.counterparty, cafe.detail) == \
           (-5.5, "NZD", "EXAMPLE CAFE AUCKLAND", "Example Cafe", "Example Cafe", "CARD_PAYMENT")
    assert salary.amount == 1500 and salary.reference == "PAY JAN WAGES" and salary.detail == "TRANSFER"
    assert salary.merchant is None and salary.counterparty is None        # other_account stays in raw only
    assert interest.is_interest is True and interest.detail is None
    assert power.amount == -80.10 and power.detail == "DIRECT_DEBIT" and power.reference == "DD ACC 1"
    assert cafe.raw["category"]["name"] == "Cafes and restaurants"          # the provider's category is kept in raw only


def test_currency_comes_from_the_account_and_accounts_are_read_once_when_needed():
    transport = FixtureTransport(akahu_routes())
    provider = AkahuProvider(transport, sleep=lambda s: None)
    _txs(provider)
    assert [p for p, _ in transport.calls].count("/accounts") == 1


def test_an_account_without_a_transaction_feed_is_refused():
    provider = AkahuProvider(FixtureTransport(akahu_routes()), sleep=lambda s: None)
    with pytest.raises(ProviderError, match="not readable"):
        list(provider.iter_transactions("acc_cl0000000000000000000003", *WINDOW))


# --- errors -------------------------------------------------------------------------------------------------------

def _erroring(*statuses, headers=None):
    """A provider whose /accounts answers the given statuses in turn (the last one repeats)."""
    answers = list(statuses)
    sleeps = []

    def respond(params):
        status = answers.pop(0) if len(answers) > 1 else answers[0]
        if status == 200:
            return 200, {}, {"success": True, "items": []}
        return status, headers or {}, {"success": False, "message": f"message {status}"}

    return sleeps, AkahuProvider(FixtureTransport({"/accounts": respond}), sleep=sleeps.append)


@pytest.mark.parametrize("status", [401, 403])
def test_auth_failures(status):
    _, p = _erroring(status)
    with pytest.raises(ProviderAuthError) as e:
        p.list_accounts()
    assert e.value.status == status and "message" in str(e.value)


def test_one_rate_limit_is_waited_out():
    sleeps, p = _erroring(429, 200)
    assert p.list_accounts() == []
    assert sleeps == [2.0]


def test_retry_after_is_honoured_when_given():
    sleeps, p = _erroring(429, 200, headers={"retry-after": "5"})
    p.list_accounts()
    assert sleeps == [5.0]


def test_a_second_rate_limit_is_raised():
    _, p = _erroring(429)
    with pytest.raises(RateLimited):
        p.list_accounts()


def test_server_errors_are_provider_errors():
    _, p = _erroring(500)
    with pytest.raises(ProviderError) as e:
        p.list_accounts()
    assert e.value.status == 500 and not isinstance(e.value, ProviderAuthError)
