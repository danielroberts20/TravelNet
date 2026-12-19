"""
Shared fixtures for the bank API layer (server/app/banking/).

Every provider is tested through a FixtureTransport that serves invented JSON shaped like the provider's published
schema (fixtures/<provider>/). The database is in-memory and built from the real table DDL, so a schema change in
the app is seen here too. Location, FX and cost-of-living lookups are patched out: they have their own tests.
"""

import sqlite3
from unittest.mock import patch

import pytest

from bank_fixtures import akahu_routes, endute_routes, up_routes
from banking.providers.akahu import AkahuProvider
from banking.providers.endute import EnduteProvider
from banking.providers.up import UpProvider
from banking.transport import FixtureTransport
from database.banking import accounts as accounts_module
from database.banking import staging as staging_module
from database.transaction import table as transactions_module


@pytest.fixture
def db():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute(transactions_module._DDL)
    transactions_module.add_missing_columns(conn, "transactions", transactions_module._ADDED_COLUMNS)
    conn.execute(accounts_module._DDL)
    conn.execute(staging_module._DDL)
    yield conn
    conn.close()


@pytest.fixture
def endute():
    transport = FixtureTransport(endute_routes())
    provider = EnduteProvider(transport, sleep=lambda s: None)
    provider.transport = transport   # tests read transport.calls
    return provider


@pytest.fixture
def akahu():
    transport = FixtureTransport(akahu_routes())
    provider = AkahuProvider(transport, sleep=lambda s: None)
    provider.transport = transport
    return provider


@pytest.fixture
def up():
    transport = FixtureTransport(up_routes())
    provider = UpProvider(transport, sleep=lambda s: None)
    provider.transport = transport
    return provider


@pytest.fixture(autouse=True)
def no_enrichment_lookups():
    """FX is a fixed 1:1 (the fixtures are GBP), no location, no cost of living."""
    with patch("banking.mapping.convert_to_gbp", side_effect=lambda amount, cur, day: amount), \
         patch("banking.mapping.get_closest_lat_lon_by_timestamp", return_value=(None, None)), \
         patch("banking.mapping.get_nearest_lat_lon_within_hours", return_value=(None, None)), \
         patch("banking.mapping.get_place_id", return_value=None), \
         patch("banking.mapping.get_col_entry", return_value=None):
        yield
