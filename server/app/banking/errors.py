"""
banking/errors.py
~~~~~~~~~~~~~~~~~
Errors a provider adapter raises. Messages hold the provider's error code and text, never a key or a URL with one.
"""


class ProviderError(Exception):
    """Anything a provider call can fail with. `code` is the provider's machine code when it gave one."""

    def __init__(self, message: str, code: str | None = None, status: int | None = None):
        super().__init__(message)
        self.code = code
        self.status = status


class ProviderAuthError(ProviderError):
    """The key is missing, wrong or revoked (or the account is not entitled). Every account of the provider fails."""


class SubscriptionLapsed(ProviderAuthError):
    """The key is valid but the paid subscription has lapsed. Access resumes on renewal."""


class RateLimited(ProviderError):
    def __init__(self, message: str, retry_after: float | None = None, **kw):
        super().__init__(message, **kw)
        self.retry_after = retry_after
