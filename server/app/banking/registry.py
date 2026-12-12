"""
banking/registry.py
~~~~~~~~~~~~~~~~~~~
Which bank API providers are switched on. A provider is on when its key is in .env; otherwise the sync flow and the
CLI skip it. A new provider adds one line here.
"""

from banking.providers.base import BankProvider
from banking.providers.akahu import BASE_URL as AKAHU_BASE_URL, AkahuProvider
from banking.providers.endute import BASE_URL as ENDUTE_BASE_URL, EnduteProvider
from banking.providers.up import BASE_URL as UP_BASE_URL, UpProvider
from banking.transport import HttpTransport


def configured_providers() -> dict[str, BankProvider]:
    from config.settings import settings

    providers: dict[str, BankProvider] = {}
    if settings.endute_api_key:
        providers["endute"] = EnduteProvider(HttpTransport(ENDUTE_BASE_URL, settings.endute_api_key))
    if settings.akahu_app_token and settings.akahu_user_token:
        providers["akahu"] = AkahuProvider(HttpTransport(
            AKAHU_BASE_URL, settings.akahu_user_token, extra_headers={"X-Akahu-Id": settings.akahu_app_token}))
    if settings.up_api_token:
        providers["up"] = UpProvider(HttpTransport(UP_BASE_URL, settings.up_api_token))
    return providers
