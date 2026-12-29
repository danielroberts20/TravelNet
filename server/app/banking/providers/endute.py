"""
banking/providers/endute.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~
Endute Connect (https://endute.com/connect/docs): a read-only open banking API for the owner's own accounts.

Facts this adapter relies on (from Endute's public docs and OpenAPI schema, read 2026-12-12):
  - GET /v1/accounts returns a JSON array of accounts; `id` (uuid) never changes.
  - GET /v1/accounts/{id}/transactions returns {"next", "previous", "results"}, newest first, up to 100 per page.
    The cursor is inside the `next` URL. `from`/`to` (YYYY-MM-DD) filter on booking_date, inclusive. A row on a page
    boundary can repeat once, so rows are de-duplicated on `id`.
  - `amount` is a signed decimal string (negative = money out). There is no time of day: only booking_date and
    value_date.
  - Pending rows (only sent with include_pending=true, which this adapter never asks for) get a new id when they
    book, so they are not stored.
  - Errors: {"error": {"code", "message"}}. 401 = bad key; 403 subscription_lapsed = paid plan lapsed (the key
    is not revoked); 429 carries Retry-After.
"""

import logging
import time
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Callable, Iterator
from urllib.parse import parse_qs, urlparse

from banking.errors import ProviderAuthError, ProviderError, RateLimited, SubscriptionLapsed
from banking.models import ProviderAccount, ProviderBalance, ProviderTransaction
from banking.providers.base import BankProvider
from banking.transport import Transport

logger = logging.getLogger(__name__)

BASE_URL = "https://api.endute.com/v1"

#: value_date is used as the day a transaction happened when it is at most this many days before the booking date;
#: anything further apart is treated as the bank's quirk and the booking date is used.
MAX_VALUE_DATE_LEAD_DAYS = 7
#: hard stop on pagination, far above any real account (100 rows a page)
MAX_PAGES = 500


def _parse_dt(value) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None


def _cursor_from(next_url: str | None) -> str | None:
    if not next_url:
        return None
    values = parse_qs(urlparse(next_url).query).get("cursor")
    return values[0] if values else None


def transaction_date(booking: date, value: date | None) -> date:
    """The day the transaction most likely happened.

    For card payments the value date is usually the purchase day and the booking date a day or two later, so the
    value date is used when it falls within MAX_VALUE_DATE_LEAD_DAYS before the booking date. A value date after the
    booking date, or long before it, falls back to the booking date.
    """
    if value is not None and 0 <= (booking - value).days <= MAX_VALUE_DATE_LEAD_DAYS:
        return value
    return booking


class EnduteProvider(BankProvider):
    name = "endute"
    id_prefix = "END"
    supports_webhooks = True

    def __init__(self, transport: Transport, sleep: Callable[[float], None] = time.sleep, max_retry_wait: float = 60.0):
        self._t = transport
        self._sleep = sleep
        self._max_retry_wait = max_retry_wait

    # --- HTTP -----------------------------------------------------------------------------------------------------

    def _get(self, path: str, params: dict | None = None):
        """GET with one retry after a 429. Raises the matching ProviderError for any non-2xx."""
        for attempt in (1, 2):
            status, headers, body = self._t.get(path, params)
            if 200 <= status < 300:
                return body
            err = body.get("error", {}) if isinstance(body, dict) else {}
            code, message = err.get("code"), err.get("message") or f"HTTP {status}"
            if status == 429:
                retry_after = _retry_after(headers)
                if attempt == 1 and retry_after is not None and retry_after <= self._max_retry_wait:
                    logger.info("Endute rate limit: waiting %.0f s", retry_after)
                    self._sleep(retry_after)
                    continue
                raise RateLimited(f"Endute: {message}", retry_after=retry_after, code=code, status=status)
            if status == 403 and code == "subscription_lapsed":
                raise SubscriptionLapsed(f"Endute: {message}", code=code, status=status)
            if status in (401, 403):
                raise ProviderAuthError(f"Endute: {code or 'forbidden'}: {message}", code=code, status=status)
            raise ProviderError(f"Endute: {code or status}: {message}", code=code, status=status)
        raise AssertionError("unreachable")

    # --- BankProvider ---------------------------------------------------------------------------------------------

    def list_accounts(self) -> list[ProviderAccount]:
        body = self._get("/accounts")
        items = body if isinstance(body, list) else (body or {}).get("results", [])
        return [
            ProviderAccount(
                external_id=str(a["id"]),
                currency=(a.get("currency") or "").upper(),
                institution=a.get("institution"),
                name=a.get("name"),
                account_type=a.get("account_type"),
                status=a.get("status"),
                sandbox=bool(a.get("sandbox")),
                data_received_at=_parse_dt(a.get("last_synced_at")),
                consent_renewal_due=_parse_dt(a.get("consent_renewal_due")),
            )
            for a in items
        ]

    def balance(self, external_account_id: str) -> ProviderBalance | None:
        body = self._get(f"/accounts/{external_account_id}/balances")
        amount = _to_float((body or {}).get("balance")) if isinstance(body, dict) else None
        if amount is None:
            return None
        return ProviderBalance(amount=amount, currency=(body.get("currency") or "").upper(),
                               checked_at=_parse_dt(body.get("fetched_at")))

    def pending_total(self, external_account_id: str, date_from: date, date_to: date) -> float:
        return round(sum(t.amount for t in self._all(external_account_id, date_from, date_to, include_pending="true")
                         if t.pending), 2)

    def iter_transactions(self, external_account_id: str, date_from: date, date_to: date) -> Iterator[ProviderTransaction]:
        return (t for t in self._all(external_account_id, date_from, date_to) if not t.pending)

    def _all(self, external_account_id: str, date_from: date, date_to: date, **extra: str) -> Iterator[ProviderTransaction]:
        """Every transaction in the window. Endute leaves pending ones out unless include_pending is sent."""
        path = f"/accounts/{external_account_id}/transactions"
        params = {"from": date_from.isoformat(), "to": date_to.isoformat(), **extra}
        seen: set[str] = set()
        for _ in range(MAX_PAGES):
            body = self._get(path, params) or {}
            for item in body.get("results", []):
                tx = self._to_transaction(item)
                if tx is None or tx.external_id in seen:
                    continue
                seen.add(tx.external_id)
                yield tx
            cursor = _cursor_from(body.get("next"))
            if not cursor:
                return
            params = {**params, "cursor": cursor}
        raise ProviderError(f"Endute: more than {MAX_PAGES} pages for one account; stopping")

    @staticmethod
    def _to_transaction(item: dict) -> ProviderTransaction | None:
        try:
            booking = date.fromisoformat(item["booking_date"])
            value = date.fromisoformat(item["value_date"]) if item.get("value_date") else None
            amount = float(Decimal(str(item["amount"])))
        except (KeyError, ValueError, InvalidOperation, TypeError):
            logger.warning("Endute: skipping a transaction with a missing or malformed date/amount (id %s)", item.get("id"))
            return None
        enrichment = item.get("enrichment") or {}
        return ProviderTransaction(
            external_id=str(item["id"]),
            booking_date=booking,
            transaction_date=transaction_date(booking, value),
            amount=amount,
            currency=(item.get("currency") or "").upper(),
            description=item.get("description") or "",
            counterparty=item.get("counterparty"),
            merchant=enrichment.get("merchant_name"),
            merchant_category_code=item.get("merchant_category_code"),
            bank_transaction_code=item.get("bank_transaction_code"),
            pending=bool(item.get("pending")),
            provider_code=item.get("proprietary_bank_transaction_code"),
            value_date=value,
            entry_reference=item.get("entry_reference"),
            upstream_id=item.get("upstream_transaction_id"),
            provider_category=enrichment.get("category"),
            provider_confidence=_to_float(enrichment.get("confidence")),
            brand_domain=enrichment.get("brand_domain"),
            raw=item,
        )


def _to_float(value) -> float | None:
    try:
        return None if value is None else float(value)
    except (TypeError, ValueError):
        return None


def _retry_after(headers: dict) -> float | None:
    for k, v in (headers or {}).items():
        if k.lower() == "retry-after":
            try:
                return float(v)
            except (TypeError, ValueError):
                return None
    return None
