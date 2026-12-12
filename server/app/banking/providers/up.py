"""
banking/providers/up.py
~~~~~~~~~~~~~~~~~~~~~~~
Up (https://developer.up.com.au), Australia, through a free personal access token (personal use only; one token at
a time). Read-only here: this adapter never uses the tag, category or webhook-write endpoints.

Facts this adapter relies on (from Up's public docs, read 2026-12-12; not yet checked against a live account):
  - Base https://api.up.com.au/api/v1, `Authorization: Bearer <token>`. Errors are
    {"errors": [{"status", "title", "detail"}]}: 401 bad token, 429 rate limited (limits not published).
  - GET /accounts -> {"data": [...], "links": {"next"}}. An account has `id` and attributes `displayName`,
    `accountType` (TRANSACTIONAL, SAVER, HOME_LOAN) and `balance` {currencyCode, value}.
  - GET /accounts/{id}/transactions -> {"data": [...], "links": {"next"}}, newest first, `page[size]` up to about
    1000, `filter[status]` HELD or SETTLED, `filter[since]` / `filter[until]` RFC 3339. The next link is followed by
    reusing its query. Only SETTLED rows are read: a held row's amount can change when it settles.
  - A transaction has `id`, attributes `status`, `rawText`, `description` (the merchant for purchases), `message`,
    `amount` {currencyCode, value} (a signed decimal string, negative = money out), `foreignAmount`,
    `cardPurchaseMethod`, `settledAt`, `createdAt` (RFC 3339 with the local offset: a real time of day), and
    `transactionType`, plus relationships (`transferAccount` is set for a move between the owner's own accounts).
  - Round-up and cashback details stay in `raw`.
"""

import logging
import re
import time
from datetime import date, datetime, time as dtime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Callable, Iterator
from urllib.parse import parse_qs, urlparse

from banking.errors import ProviderAuthError, ProviderError, RateLimited
from banking.models import ProviderAccount, ProviderTransaction
from banking.providers.base import BankProvider
from banking.transport import Transport

logger = logging.getLogger(__name__)

BASE_URL = "https://api.up.com.au/api/v1"
PAGE_SIZE = 100
MAX_PAGES = 500
DEFAULT_RETRY_WAIT = 2.0
#: `filter[since]` is applied to the creation time (not documented, so assumed); a purchase can settle days after it
#: was created, so the query reaches this many days further back and the settle date is checked afterwards.
SINCE_SLACK_DAYS = 8

_ACCOUNT_TYPE = {"TRANSACTIONAL": "current", "SAVER": "savings", "HOME_LOAN": "loan"}
# pattern on attributes.transactionType (lower case) -> transactions.transaction_detail; first match wins
_TYPE_DETAIL = (
    (r"direct debit", "DIRECT_DEBIT"), (r"\batm\b", "ATM"), (r"\bfees?\b", "FEE"),
    (r"transfer", "TRANSFER"), (r"\bbpay\b", "TRANSFER"), (r"\bosko\b", "TRANSFER"), (r"direct credit", "TRANSFER"),
    (r"\bpayment\b", "TRANSFER"),
)


def _dt(value) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None


def _utc(day: date, t: dtime) -> str:
    return datetime.combine(day, t, tzinfo=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class UpProvider(BankProvider):
    name = "up"
    id_prefix = "UP"
    supports_webhooks = True

    def __init__(self, transport: Transport, sleep: Callable[[float], None] = time.sleep, max_retry_wait: float = 60.0):
        self._t = transport
        self._sleep = sleep
        self._max_retry_wait = max_retry_wait

    def _get(self, path: str, params: dict | None = None):
        for attempt in (1, 2):
            status, headers, body = self._t.get(path, params)
            if 200 <= status < 300:
                return body
            errors = body.get("errors") if isinstance(body, dict) else None
            first = errors[0] if errors and isinstance(errors[0], dict) else {}
            code = first.get("title")
            message = first.get("detail") or code or f"HTTP {status}"
            if status == 429:
                wait = _retry_after(headers) or DEFAULT_RETRY_WAIT
                if attempt == 1 and wait <= self._max_retry_wait:
                    logger.info("Up rate limit: waiting %.0f s", wait)
                    self._sleep(wait)
                    continue
                raise RateLimited(f"Up: {message}", retry_after=wait, code=code, status=status)
            if status in (401, 403):
                raise ProviderAuthError(f"Up: {message}", code=code, status=status)
            raise ProviderError(f"Up: {message}", code=code, status=status)
        raise AssertionError("unreachable")

    def _pages(self, path: str, params: dict) -> Iterator[dict]:
        """Every item of a paginated list, following links.next (whose query already holds the filters and cursor)."""
        for _ in range(MAX_PAGES):
            body = self._get(path, params) or {}
            yield from body.get("data", [])
            next_url = (body.get("links") or {}).get("next")
            if not next_url:
                return
            params = {k: v[0] for k, v in parse_qs(urlparse(next_url).query).items()}
        raise ProviderError(f"Up: more than {MAX_PAGES} pages; stopping")

    def list_accounts(self) -> list[ProviderAccount]:
        accounts = []
        for a in self._pages("/accounts", {"page[size]": PAGE_SIZE}):
            attrs = a.get("attributes") or {}
            accounts.append(ProviderAccount(
                external_id=str(a["id"]),
                currency=((attrs.get("balance") or {}).get("currencyCode") or "AUD").upper(),
                institution="Up",
                name=attrs.get("displayName"),
                account_type=_ACCOUNT_TYPE.get(attrs.get("accountType")),
            ))
        return accounts

    def iter_transactions(self, external_account_id: str, date_from: date, date_to: date) -> Iterator[ProviderTransaction]:
        params = {
            "page[size]": PAGE_SIZE,
            "filter[status]": "SETTLED",
            "filter[since]": _utc(date_from - timedelta(days=SINCE_SLACK_DAYS), dtime(0, 0)),
            "filter[until]": _utc(date_to + timedelta(days=1), dtime(23, 59, 59)),
        }
        seen: set[str] = set()
        for item in self._pages(f"/accounts/{external_account_id}/transactions", params):
            tx = self._to_transaction(item)
            if tx is None or tx.external_id in seen:
                continue
            seen.add(tx.external_id)
            if date_from <= tx.booking_date <= date_to:
                yield tx

    @staticmethod
    def _to_transaction(item: dict) -> ProviderTransaction | None:
        attrs = item.get("attributes") or {}
        if attrs.get("status") != "SETTLED":
            return None            # held: not stored, it settles under the same id with its final amount
        try:
            created = _dt(attrs["createdAt"])
            settled = _dt(attrs.get("settledAt")) or created
            money = attrs["amount"]
            amount = float(Decimal(str(money["value"])))
            currency = str(money["currencyCode"]).upper()
            external_id = str(item["id"])
            if created is None:
                raise ValueError("createdAt")
        except (KeyError, ValueError, InvalidOperation, TypeError):
            logger.warning("Up: skipping a transaction with a missing or malformed id/date/amount (id %s)", item.get("id"))
            return None
        relationships = item.get("relationships") or {}
        own_transfer = bool((relationships.get("transferAccount") or {}).get("data"))
        kind = (attrs.get("transactionType") or "").lower()
        card = attrs.get("cardPurchaseMethod")
        if card:
            detail = "CARD_PAYMENT"
        elif own_transfer:
            detail = "TRANSFER"
        else:
            detail = next((d for pattern, d in _TYPE_DETAIL if re.search(pattern, kind)), None)
        return ProviderTransaction(
            external_id=external_id,
            # each date is in the offset the timestamp carries: the account holder's local day
            booking_date=settled.date(),
            transaction_date=created.date(),
            amount=amount,
            currency=currency,
            description=attrs.get("rawText") or attrs.get("description") or "",
            occurred_at=created.astimezone(timezone.utc),
            counterparty=attrs.get("description"),
            merchant=attrs.get("description") if card else None,
            reference=attrs.get("message"),
            detail=detail,
            is_internal=own_transfer or None,
            is_interest="interest" in kind,
            raw=item,
        )


def _retry_after(headers: dict) -> float | None:
    for k, v in (headers or {}).items():
        if k.lower() == "retry-after":
            try:
                return float(v)
            except (TypeError, ValueError):
                return None
    return None
