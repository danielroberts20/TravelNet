"""
Helpers for the bank API tests (imported by conftest.py and the test modules; a unique name so it never clashes
with another folder's conftest).
"""

import json
from pathlib import Path

FIXTURES = Path(__file__).parent / "fixtures"
REVOLUT_GBP = "0b0f6c2e-1111-4a7e-9d01-000000000001"


def load(provider: str, name: str):
    return json.loads((FIXTURES / provider / name).read_text())


def endute_routes(pages=("transactions_page1.json", "transactions_page2.json")) -> dict:
    """Accounts list plus a paged transactions list for the Revolut GBP account (the cursor picks page 2)."""
    page_bodies = [load("endute", p) for p in pages]

    def transactions(params):
        return 200, {}, page_bodies[1] if params.get("cursor") else page_bodies[0]

    return {
        "/accounts": load("endute", "accounts.json"),
        f"/accounts/{REVOLUT_GBP}/transactions": transactions,
    }


def add_account(db, **fields) -> int:
    base = {"provider": "endute", "external_id": REVOLUT_GBP, "currency": "GBP", "institution": "Revolut",
            "name": "Revolut GBP", "mode": "off"}
    base.update(fields)
    cols = ", ".join(base)
    db.execute(f"INSERT INTO bank_accounts ({cols}) VALUES ({', '.join('?' for _ in base)})", tuple(base.values()))
    db.commit()
    return db.execute("SELECT id FROM bank_accounts WHERE provider = ? AND external_id = ?",
                      (base["provider"], base["external_id"])).fetchone()[0]


def account(db, account_id: int) -> dict:
    return dict(db.execute("SELECT * FROM bank_accounts WHERE id = ?", (account_id,)).fetchone())


AKAHU_CHECKING = "acc_cl0000000000000000000001"
UP_SPENDING = "a1000000-0000-4000-8000-000000000001"
UP_SAVER = "a1000000-0000-4000-8000-000000000002"


def akahu_routes() -> dict:
    """Accounts plus a paged transaction list for the checking account (the cursor picks page 2)."""
    pages = [load("akahu", "transactions_page1.json"), load("akahu", "transactions_page2.json")]
    return {
        "/accounts": load("akahu", "accounts.json"),
        f"/accounts/{AKAHU_CHECKING}/transactions": lambda params: (200, {}, pages[1] if params.get("cursor") else pages[0]),
    }


def up_routes() -> dict:
    """Accounts plus a paged transaction list for the spending account (the next link's page[after] picks page 2)."""
    pages = [load("up", "transactions_page1.json"), load("up", "transactions_page2.json")]
    return {
        "/accounts": load("up", "accounts.json"),
        f"/accounts/{UP_SPENDING}/transactions": lambda params: (200, {}, pages[1] if params.get("page[after]") else pages[0]),
    }


def queue_tables(db) -> None:
    """The shared review queue (with the review-overhaul columns) and its audit log, on an in-memory database."""
    from database.review import actions as actions_module, queue as queue_module

    db.execute(queue_module._DDL)
    for name, decl in queue_module._ADDED_COLUMNS:
        db.execute(f"ALTER TABLE review_queue ADD COLUMN {name} {decl}")
    db.execute(actions_module._DDL)
    from database.review import rules as rules_module

    db.execute(rules_module._DDL)
    db.commit()
