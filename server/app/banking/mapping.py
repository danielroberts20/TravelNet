"""
banking/mapping.py
~~~~~~~~~~~~~~~~~~
Turn a ProviderTransaction into a transactions row, with the same enrichment the file-upload ingests apply:
GBP amount, place, cost of living, and the internal-transfer / interest flags.

Categories are never taken from a provider: the provider's own category stays in `raw`, and the
categorise-transactions flow (with the owner's corrections) remains the only source of `category`.
"""

import json
import re
from datetime import date, datetime, time, timedelta, timezone

from banking.models import ProviderTransaction
from database.connection import to_iso_str
from database.cost_of_living.queries import get_col_entry, get_uk_col_index
from database.exchange.fx import convert_to_gbp
from database.location.geocoding import get_place_id
from database.transaction.ingest import revolut as revolut_ingest
from database.transaction.ingest import wise as wise_ingest
from database.transaction.ingest.util import (
    get_closest_lat_lon_by_timestamp,
    get_nearest_lat_lon_within_hours,
    maybe_mark_internal,
)

# ISO 20022 bank transaction code family (the middle part of e.g. PMNT-CCRD-POSD) -> transactions.transaction_detail,
# in the same vocabulary the upload ingests use.
_FAMILY_DETAIL = {
    "CCRD": "CARD_PAYMENT",   # customer card transactions
    "MCRD": "CARD_PAYMENT",
    "ICDT": "TRANSFER",       # issued credit transfer
    "RCDT": "TRANSFER",       # received credit transfer
    "IDDT": "DIRECT_DEBIT",
    "RDDT": "DIRECT_DEBIT",
    "CWDL": "ATM",
    "CNTR": "ATM",            # counter transactions (cash)
    "FEES": "FEE",
    "CHRG": "FEE",
}

GENERIC_INTEREST_KEYWORDS = ("interest",)

_REVOLUT_ID = re.compile(r"([0-9a-f]{8})-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
_WISE_CARD_ID = re.compile(r"\d+\.(?:FEE-)?CARD-\d+\.(\d{13})")
MAX_ID_TIME_LEAD_DAYS = 10      # a card payment can be booked this long after it was made


def _provider_detail(tx: ProviderTransaction, account: dict) -> str | None:
    """The bank's own type, put into the same vocabulary as that bank's file upload (so API and upload rows agree)."""
    code = (tx.provider_code or "").strip()
    if not code:
        return None
    kind = _bank_kind(account)
    if kind == "revolut":
        return revolut_ingest._map_detail_type(code)
    if kind == "wise":
        return wise_ingest.DETAIL_TYPE_MAP.get(code, code)
    return code


def transaction_detail(tx: ProviderTransaction, account: dict | None = None) -> str | None:
    if tx.detail:
        return tx.detail
    own = _provider_detail(tx, account or {})
    if own:
        return own
    code = (tx.bank_transaction_code or "").upper().split("-")
    if len(code) >= 2 and code[1] in _FAMILY_DETAIL:
        return _FAMILY_DETAIL[code[1]]
    if tx.merchant_category_code:
        return "CARD_PAYMENT"
    return None


def _bank_kind(account: dict) -> str:
    name = f"{account.get('bank') or ''} {account.get('institution') or ''}".lower()
    if "revolut" in name:
        return "revolut"
    if "wise" in name or "transferwise" in name:
        return "wise"
    return "other"


def flags(tx: ProviderTransaction, account: dict) -> tuple[int, int]:
    """(is_internal, is_interest) from the bank's type and description, by the same rules as that bank's upload ingest."""
    desc = tx.description or ""
    low = desc.lower()
    kind = _bank_kind(account)
    if kind == "revolut":
        return int(revolut_ingest._is_internal(tx.provider_code or "", desc)), int(revolut_ingest._is_interest(desc))
    if kind == "wise":
        internal = any(kw in low for kw in wise_ingest.INTERNAL_DESCRIPTION_KEYWORDS)
        interest = any(kw in low for kw in wise_ingest.INTEREST_DESCRIPTION_KEYWORDS)
        return int(internal), int(interest)
    return 0, int(any(kw in low for kw in GENERIC_INTEREST_KEYWORDS))


def time_in_id(tx: ProviderTransaction, account: dict) -> datetime | None:
    """The moment of the payment, read from the bank's own id, when the provider gives only a date.

    Revolut ids are UUIDs whose first 8 hex digits are the unix time in seconds. A Wise card id ends in the unix time in
    milliseconds (``<balance>.CARD-<n>.<ms>``, and the same for its fee). Other Wise ids and NatWest's hold no time. A
    time more than MAX_ID_TIME_LEAD_DAYS before the provider's dates, or more than a day after them, is not trusted.
    """
    upstream = tx.upstream_id or ""
    kind = _bank_kind(account)
    if kind == "revolut" and (m := _REVOLUT_ID.fullmatch(upstream)):
        seconds = int(m[1], 16)
    elif kind == "wise" and (m := _WISE_CARD_ID.fullmatch(upstream)):
        seconds = int(m[1]) / 1000
    else:
        return None
    moment = datetime.fromtimestamp(seconds, timezone.utc).replace(microsecond=0)
    first = min(tx.transaction_date, tx.booking_date) - timedelta(days=MAX_ID_TIME_LEAD_DAYS)
    last = max(tx.transaction_date, tx.booking_date) + timedelta(days=1)
    return moment if first <= moment.date() <= last else None


def occurred_at(tx: ProviderTransaction, account: dict) -> datetime | None:
    return tx.occurred_at or time_in_id(tx, account)


def day_of(tx: ProviderTransaction, account: dict) -> date:
    """The UTC date the row will carry, which is what the uploads' cutover compares with start_date too."""
    moment = occurred_at(tx, account)
    return moment.astimezone(timezone.utc).date() if moment else tx.transaction_date


def timestamp_for(tx: ProviderTransaction, account: dict | None = None) -> str:
    """ISO UTC timestamp. With no time of day, noon UTC on the transaction date, as the CommBank ingest does: noon UTC
    falls on the same local date anywhere within 12 hours of UTC, so the daily summary puts it on the right day."""
    moment = occurred_at(tx, account or {})
    if moment is not None:
        return to_iso_str(moment)
    return to_iso_str(datetime.combine(tx.transaction_date, time(12, 0), tzinfo=timezone.utc))


def source_for(account: dict, provider_name: str) -> str:
    """transactions.source for an account: its source_label, else the bank's name, so a row says where it came from."""
    bank = re.sub(r"[^a-z0-9]+", "_", (account.get("institution") or "").lower()).strip("_")
    return account.get("source_label") or bank or f"{provider_name}_{account['id']}"


def to_row(tx: ProviderTransaction, account: dict, provider_name: str, id_prefix: str, conn) -> dict:
    """A dict with every transactions column (plus none extra), ready for INSERT. `account` is a bank_accounts row."""
    ts = timestamp_for(tx, account)
    lat = lon = None
    if occurred_at(tx, account) is not None:
        lat, lon = get_closest_lat_lon_by_timestamp(conn, ts)
    if lat is None:
        lat, lon = get_nearest_lat_lon_within_hours(conn, ts)
    place_id = get_place_id(lat, lon, conn=conn)

    amount_gbp = convert_to_gbp(tx.amount, tx.currency, tx.transaction_date)
    col = get_col_entry(lat=lat, lon=lon, conn=conn)
    col_id = col["id"] if col else None
    amount_normalised = (
        amount_gbp * (get_uk_col_index(conn) / col["col_index"])
        if col and amount_gbp is not None and col["col_index"]
        else None
    )

    is_internal, is_interest = flags(tx, account)
    is_internal = int(bool(is_internal or tx.is_internal))
    is_interest = int(bool(is_interest or tx.is_interest))
    outgoing = tx.amount < 0
    row = {
        "id": f"{id_prefix}-{tx.external_id}",
        "source": source_for(account, provider_name),
        "bank": account.get("bank") or account.get("institution") or provider_name,
        "timestamp": ts,
        "amount": tx.amount,
        "currency": tx.currency or account.get("currency"),
        "amount_gbp": amount_gbp,
        "amount_normalised": amount_normalised,
        "description": tx.description or None,
        "payment_reference": tx.reference,
        "payer": None if outgoing else tx.counterparty,
        "payee": tx.counterparty if outgoing else None,
        "merchant": tx.merchant,
        "fees": 0.0,
        "transaction_type": "DEBIT" if outgoing else "CREDIT",
        "transaction_detail": transaction_detail(tx, account),
        "state": "COMPLETED",
        "is_internal": is_internal,
        "is_interest": is_interest,
        "running_balance": None,
        "place_id": place_id,
        "col_id": col_id,
        "category": None,
        "sub_category": None,
        "confidence": None,
        "raw": json.dumps(tx.raw, ensure_ascii=False, sort_keys=True),
        "provider": provider_name,
        "external_id": tx.external_id,
        "bank_code": tx.provider_code,
        "booking_date": tx.booking_date.isoformat() if tx.booking_date else None,
        "value_date": tx.value_date.isoformat() if tx.value_date else None,
        "entry_reference": tx.entry_reference,
        "upstream_id": tx.upstream_id,
        "provider_category": tx.provider_category,
        "provider_confidence": tx.provider_confidence,
        "brand_domain": tx.brand_domain,
    }
    return maybe_mark_internal(row)
