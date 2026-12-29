"""
banking/models.py
~~~~~~~~~~~~~~~~~
What every provider adapter returns. Providers fill these from their own JSON; nothing after the adapter knows which
provider a row came from, except through `provider` and `raw`.
"""

from dataclasses import dataclass, field
from datetime import date, datetime


@dataclass(frozen=True)
class ProviderAccount:
    external_id: str
    currency: str
    institution: str | None = None
    name: str | None = None
    account_type: str | None = None          # current, savings, credit_card, cash, loan, investment
    status: str | None = None
    sandbox: bool = False
    data_received_at: datetime | None = None  # when the provider last received data from the bank (UTC)
    consent_renewal_due: datetime | None = None


@dataclass(frozen=True)
class ProviderBalance:
    amount: float                            # as the bank shows it, so with pending payments already taken off
    currency: str
    checked_at: datetime | None = None       # when the provider last asked the bank (UTC)


@dataclass(frozen=True)
class ProviderTransaction:
    external_id: str
    booking_date: date
    transaction_date: date                   # best estimate of the day it happened (see each provider)
    amount: float                            # signed: negative = money out
    currency: str
    description: str
    occurred_at: datetime | None = None      # exact time, when the provider gives one (UTC)
    counterparty: str | None = None
    merchant: str | None = None
    merchant_category_code: str | None = None
    bank_transaction_code: str | None = None  # ISO 20022 domain-family-subfamily, e.g. PMNT-CCRD-POSD
    pending: bool = False
    reference: str | None = None             # the payer's/payee's reference or message -> transactions.payment_reference
    detail: str | None = None                # already in transaction_detail vocabulary (CARD_PAYMENT, TRANSFER, ...); wins over the ISO code
    is_internal: bool | None = None          # the provider knows it is a move between the owner's own accounts
    is_interest: bool | None = None
    provider_code: str | None = None         # the bank's own transaction type (Endute proprietary_bank_transaction_code)
    value_date: date | None = None
    entry_reference: str | None = None       # links a fee or part-payment to its parent
    upstream_id: str | None = None           # the bank's own id
    provider_category: str | None = None     # the provider's category guess; stays out of `category`
    provider_confidence: float | None = None
    brand_domain: str | None = None
    raw: dict = field(default_factory=dict)  # the provider's JSON for this transaction, stored as transactions.raw
