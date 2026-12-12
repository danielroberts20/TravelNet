"""
banking/providers/akahu.py
~~~~~~~~~~~~~~~~~~~~~~~~~~
Akahu (https://developers.akahu.nz), New Zealand open banking, through a free *personal app*: one user, the owner's
own accounts, no OAuth, no webhooks (poll only).

Facts this adapter relies on (from Akahu's public docs, read 2026-12-12; not yet checked against a live account):
  - Base https://api.akahu.io/v1. Every call carries `Authorization: Bearer <user access token>` and
    `X-Akahu-Id: <app id token>`. Errors are {"success": false, "message": ...}: 401 token invalid, 403 forbidden
    (also a missing X-Akahu-Id), 429 rate limited (no Retry-After documented).
  - GET /accounts -> {"items": [...]}. An account has `_id` (acc_...), `connection` {name, ...}, `name`, `status`
    (ACTIVE/INACTIVE), `type` (CHECKING, SAVINGS, CREDITCARD, KIWISAVER, ...), `attributes` (TRANSACTIONS is needed
    to read its transactions), `balance` {currency, current, ...} and `refreshed` {transactions: <ISO time>, ...}.
  - GET /accounts/{id}/transactions -> {"items": [...], "cursor": {"next": ...}}, 100 a page, `start` exclusive and
    `end` inclusive (ISO 8601, millisecond resolution), the same start and end on every page, stop when
    cursor.next is null. Settled transactions only: pending ones live on a separate endpoint this adapter never calls.
  - A transaction has `_id`, `date`, `description`, `amount` (signed: negative = money out, per the docs' examples),
    `type` (EFTPOS, TRANSFER, DIRECT DEBIT, INTEREST, ...), optional `merchant` {name}, `category` and `meta`
    {particulars, code, reference, other_account, conversion, card_suffix}. There is NO currency field: a
    transaction is in its account's currency.
  - `date` is the bank's transaction date as an instant, normally midnight New Zealand time, so the day is taken in
    Pacific/Auckland (taking it in UTC would move every row back a day).
  - The bank may change or remove a transaction after Akahu has reported it; a row already stored is not updated.
"""

import logging
import time
from datetime import date, datetime, time as dtime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Callable, Iterator
from zoneinfo import ZoneInfo

from banking.errors import ProviderAuthError, ProviderError, RateLimited
from banking.models import ProviderAccount, ProviderTransaction
from banking.providers.base import BankProvider
from banking.transport import Transport

logger = logging.getLogger(__name__)

BASE_URL = "https://api.akahu.io/v1"
LOCAL_TZ = ZoneInfo("Pacific/Auckland")
MAX_PAGES = 500
DEFAULT_RETRY_WAIT = 2.0

_ACCOUNT_TYPE = {
    "CHECKING": "current", "SAVINGS": "savings", "TERMDEPOSIT": "savings", "CREDITCARD": "credit_card",
    "LOAN": "loan", "KIWISAVER": "investment", "INVESTMENT": "investment", "WALLET": "cash", "FOREIGN": "current",
}
# Akahu transaction `type` -> transactions.transaction_detail (the vocabulary the upload ingests use)
_TYPE_DETAIL = {
    "EFTPOS": "CARD_PAYMENT", "CREDIT CARD": "CARD_PAYMENT",
    "TRANSFER": "TRANSFER", "PAYMENT": "TRANSFER", "STANDING ORDER": "TRANSFER", "DIRECT CREDIT": "TRANSFER",
    "DIRECT DEBIT": "DIRECT_DEBIT", "ATM": "ATM", "FEE": "FEE",
}


def _parse_dt(value) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None


def _local_date(value) -> date:
    dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return (dt.astimezone(LOCAL_TZ) if dt.tzinfo else dt).date()


def _bound(day: date, end_of_day: bool) -> str:
    """The `start` / `end` query value for a local day: `start` is exclusive, so it is one millisecond before 00:00."""
    if end_of_day:
        dt = datetime.combine(day, dtime(23, 59, 59, 999000), LOCAL_TZ)
    else:
        dt = datetime.combine(day, dtime(0, 0), LOCAL_TZ) - timedelta(milliseconds=1)
    return dt.isoformat(timespec="milliseconds")


class AkahuProvider(BankProvider):
    name = "akahu"
    id_prefix = "AKA"
    supports_webhooks = False   # personal apps have none

    def __init__(self, transport: Transport, sleep: Callable[[float], None] = time.sleep, max_retry_wait: float = 60.0):
        self._t = transport
        self._sleep = sleep
        self._max_retry_wait = max_retry_wait
        self._currency: dict[str, str] = {}

    def _get(self, path: str, params: dict | None = None):
        for attempt in (1, 2):
            status, headers, body = self._t.get(path, params)
            if 200 <= status < 300:
                return body
            message = (body.get("message") if isinstance(body, dict) else None) or f"HTTP {status}"
            if status == 429:
                wait = _retry_after(headers) or DEFAULT_RETRY_WAIT
                if attempt == 1 and wait <= self._max_retry_wait:
                    logger.info("Akahu rate limit: waiting %.0f s", wait)
                    self._sleep(wait)
                    continue
                raise RateLimited(f"Akahu: {message}", retry_after=wait, status=status)
            if status in (401, 403):
                raise ProviderAuthError(f"Akahu: {message}", status=status)
            raise ProviderError(f"Akahu: {message}", status=status)
        raise AssertionError("unreachable")

    def list_accounts(self) -> list[ProviderAccount]:
        items = (self._get("/accounts") or {}).get("items", [])
        accounts = []
        for a in items:
            if "TRANSACTIONS" not in (a.get("attributes") or []):
                continue          # KiwiSaver, investments and the like: no transaction feed to read
            connection = a.get("connection") or {}
            currency = ((a.get("balance") or {}).get("currency") or "NZD").upper()
            self._currency[str(a["_id"])] = currency
            accounts.append(ProviderAccount(
                external_id=str(a["_id"]),
                currency=currency,
                institution=connection.get("name"),
                name=a.get("name"),
                account_type=_ACCOUNT_TYPE.get(a.get("type")),
                status=a.get("status"),
                sandbox=(connection.get("name") or "").lower().startswith("demo"),
                data_received_at=_parse_dt((a.get("refreshed") or {}).get("transactions")),
                consent_renewal_due=None,     # personal apps keep ongoing access
            ))
        return accounts

    def iter_transactions(self, external_account_id: str, date_from: date, date_to: date) -> Iterator[ProviderTransaction]:
        if external_account_id not in self._currency:
            self.list_accounts()
        currency = self._currency.get(external_account_id)
        if currency is None:
            raise ProviderError(f"Akahu: account {external_account_id} is not readable (no TRANSACTIONS attribute)")
        path = f"/accounts/{external_account_id}/transactions"
        params = {"start": _bound(date_from, False), "end": _bound(date_to, True)}
        seen: set[str] = set()
        for _ in range(MAX_PAGES):
            body = self._get(path, params) or {}
            for item in body.get("items", []):
                tx = self._to_transaction(item, currency)
                if tx is None or tx.external_id in seen:
                    continue
                seen.add(tx.external_id)
                yield tx
            cursor = (body.get("cursor") or {}).get("next")
            if not cursor:
                return
            params = {**params, "cursor": cursor}
        raise ProviderError(f"Akahu: more than {MAX_PAGES} pages for one account; stopping")

    @staticmethod
    def _to_transaction(item: dict, currency: str) -> ProviderTransaction | None:
        try:
            day = _local_date(item["date"])
            amount = float(Decimal(str(item["amount"])))
            external_id = str(item["_id"])
        except (KeyError, ValueError, InvalidOperation, TypeError):
            logger.warning("Akahu: skipping a transaction with a missing or malformed id/date/amount (id %s)", item.get("_id"))
            return None
        meta = item.get("meta") or {}
        kind = (item.get("type") or "").upper()
        reference = " ".join(str(meta[k]) for k in ("particulars", "code", "reference") if meta.get(k)) or None
        return ProviderTransaction(
            external_id=external_id,
            booking_date=day,
            transaction_date=day,
            amount=amount,
            currency=currency,
            description=item.get("description") or "",
            counterparty=(item.get("merchant") or {}).get("name"),
            merchant=(item.get("merchant") or {}).get("name"),
            reference=reference,
            detail=_TYPE_DETAIL.get(kind),
            is_interest=kind == "INTEREST",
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
