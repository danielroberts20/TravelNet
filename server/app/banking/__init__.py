"""
banking/
~~~~~~~~
Bank APIs as one layer in front of the transactions table.

Each provider (Endute Connect today; Up, Akahu and others later) is one module under banking/providers/ that turns
the provider's JSON into ProviderAccount and ProviderTransaction objects. Everything after that is shared:

  providers/<name>.py   the provider's API: accounts, transactions, errors (no database access)
  transport.py          HTTP for real use, FixtureTransport for tests (a provider is tested against recorded JSON)
  mapping.py            ProviderTransaction -> a transactions row (FX, place, cost of living, internal/interest flags)
  sync.py               discovery and per-account sync: shadow -> transactions_staging, live -> transactions
  cutover.py            from a live account's start_date, file uploads for the same account are skipped
  registry.py           which providers are configured (a provider with no key in .env is off)
  cli.py                list, discover and configure accounts from the container

Per-account modes and their meaning are described in database/banking/accounts.py.
"""
