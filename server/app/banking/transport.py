"""
banking/transport.py
~~~~~~~~~~~~~~~~~~~~
How a provider reaches its API. A provider only ever calls transport.get(path, params) and gets back
(status, headers, body). HttpTransport makes the real call; FixtureTransport answers from recorded JSON, so each
provider's whole mapping can be tested without a network or a key.
"""

from typing import Callable, Protocol

import requests

Response = tuple[int, dict, object]   # (HTTP status, headers, parsed JSON body or None)


class Transport(Protocol):
    def get(self, path: str, params: dict | None = None) -> Response: ...


class HttpTransport:
    """GET against base_url with a bearer token (and any extra headers, e.g. Akahu's X-Akahu-Id). Neither the token
    nor an extra header value ever appears in an exception or log line."""

    def __init__(self, base_url: str, token: str, timeout: float = 30.0, session: requests.Session | None = None,
                 extra_headers: dict | None = None):
        self._base = base_url.rstrip("/")
        self._session = session or requests.Session()
        self._session.headers.update({"Authorization": f"Bearer {token}", "Accept": "application/json",
                                      **(extra_headers or {})})
        self._timeout = timeout

    def get(self, path: str, params: dict | None = None) -> Response:
        try:
            r = self._session.get(f"{self._base}{path}", params=params, timeout=self._timeout)
        except requests.RequestException as e:
            # requests' messages can include the URL but never the headers; keep only the exception type.
            from banking.errors import ProviderError
            raise ProviderError(f"network error: {type(e).__name__}") from None
        try:
            body = r.json()
        except ValueError:
            body = None
        return r.status_code, dict(r.headers), body


class FixtureTransport:
    """Answers GETs from a dict: path -> body, or path -> callable(params) -> Response. Records every call."""

    def __init__(self, routes: dict[str, object | Callable[[dict], Response]]):
        self._routes = routes
        self.calls: list[tuple[str, dict]] = []

    def get(self, path: str, params: dict | None = None) -> Response:
        params = dict(params or {})
        self.calls.append((path, params))
        if path not in self._routes:
            return 404, {}, {"error": {"code": "not_found", "message": f"no fixture for {path}"}}
        route = self._routes[path]
        if callable(route):
            return route(params)
        return 200, {}, route
