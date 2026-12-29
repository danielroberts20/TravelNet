"""
banking/providers/base.py
~~~~~~~~~~~~~~~~~~~~~~~~~
The contract every bank API adapter meets. An adapter talks to its API through a Transport and returns the shared
models; it never touches the database. Adding a provider = one module here, its fixtures and tests, and one entry in
banking/registry.py.
"""

from abc import ABC, abstractmethod
from datetime import date
from typing import Iterator

from banking.models import ProviderAccount, ProviderBalance, ProviderTransaction


class BankProvider(ABC):
    #: short name stored in bank_accounts.provider and transactions.provider
    name: str
    #: prefix for transactions.id, so an API row can never collide with an upload's id
    id_prefix: str
    #: the provider can push webhooks (used by a later webhook route; polling always runs)
    supports_webhooks: bool = False

    @abstractmethod
    def list_accounts(self) -> list[ProviderAccount]:
        """Every account the key can see."""

    @abstractmethod
    def iter_transactions(self, external_account_id: str, date_from: date, date_to: date) -> Iterator[ProviderTransaction]:
        """Booked transactions with a booking date in [date_from, date_to], each exactly once."""

    def balance(self, external_account_id: str) -> ProviderBalance | None:
        """The account's balance now, or None when the provider does not give one."""
        return None

    def pending_total(self, external_account_id: str, date_from: date, date_to: date) -> float:
        """The signed sum of payments the bank shows but has not booked yet (iter_transactions leaves them out)."""
        return 0.0
