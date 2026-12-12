"""
banking/registry.py
~~~~~~~~~~~~~~~~~~~
Which bank API providers are switched on. A provider is on when its key is in .env; otherwise the sync flow and the
CLI skip it. A new provider adds one line here.
"""

from banking.providers.base import BankProvider
from banking.providers.endute import BASE_URL as ENDUTE_BASE_URL, EnduteProvider
from banking.transport import HttpTransport


def configured_providers() -> dict[str, BankProvider]:
    from config.settings import settings

    providers: dict[str, BankProvider] = {}
    if settings.endute_api_key:
        providers["endute"] = EnduteProvider(HttpTransport(ENDUTE_BASE_URL, settings.endute_api_key))
    return providers
