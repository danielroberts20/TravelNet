"""POST /v1/spend-notes: token scope, parsing (CommBank, unknown banks, non-spends), catch-all storage, idempotency."""
import sqlite3
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from slowapi import _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded

from database.device_events import tokens
from database.spend_notes import table as notes
from device_events import router as dev_router
from spend_notes import router as sn_router
from spend_notes.parse import parse_notification

COLES = "$19.10 spent at Coles (Acland Court). So far this month you've spent $131.21 on Groceries."


def test_parse_commbank():
    p = parse_notification("commbank", "CommBank", COLES)
    assert (p.status, p.amount, p.currency, p.merchant) == ("parsed", 19.10, "AUD", "Coles (Acland Court)")


def test_parse_commbank_thousands():
    p = parse_notification("CommBank", "", "$1,234.50 spent at Qantas. So far this month...")
    assert p.amount == 1234.50 and p.merchant == "Qantas"


def test_parse_wise_card_payment():
    p = parse_notification("wise", "Card payment", "9.80 AUD spent at Woolworths Supermarkets.")
    assert (p.status, p.amount, p.currency, p.merchant) == ("parsed", 9.80, "AUD", "Woolworths Supermarkets")


def test_parse_revolut_paid():
    p = parse_notification("revolut", "Woolworths", "\U0001F6D2 Paid A$4.50 at Woolworths\n\u26A0\uFE0F AUD Balance: A$2.97")
    assert (p.status, p.amount, p.currency, p.merchant) == ("parsed", 4.50, "AUD", "Woolworths")


def test_parse_revolut_plain_dollar_uses_balance_currency():
    assert parse_notification("revolut", "Pret", "Paid $3.20 at Pret\nNZD Balance: $10.00").currency == "NZD"


def test_parse_wise_transfer_notice_is_not_a_spend():
    p = parse_notification("wise", "That was fast", "Your transfer of 3 GBP is now in your account.")
    assert p.status == "not_a_spend"


def test_parse_unknown_format_is_unparsed():
    assert parse_notification("wise", "Wise", "You used 4.20 GBP and 1.00 EUR at Pret").status == "unparsed"


def test_parse_non_spend():
    assert parse_notification("wise", "Wise", "You received 50 GBP from Sam").status == "not_a_spend"


@pytest.fixture
def db():
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.row_factory = sqlite3.Row
    tokens.init_schema(conn)
    notes.init_schema(conn)
    with patch("device_events.router.get_conn", lambda: conn), patch("spend_notes.router.get_conn", lambda: conn):
        yield conn


@pytest.fixture
def client(db):
    app = FastAPI()
    app.state.limiter = sn_router.limiter
    app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)
    app.include_router(sn_router.router, prefix="/v1/spend-notes")
    app.include_router(dev_router.router, prefix="/v1/device-events")
    return TestClient(app)


@pytest.fixture
def spend_token(db):
    _, plain = tokens.issue_token(db, "shortcut", [], scope=tokens.SPEND_NOTES_SCOPE)
    db.commit()
    return plain


def hdr(t):
    return {"Authorization": f"Bearer {t}"}


def body(**over):
    b = {"bank": "commbank", "description": "weekly shop", "noted_at": "2026-12-19T20:55:00+11:00",
         "notification_title": "CommBank", "notification_text": COLES}
    b.update(over)
    return b


def test_stores_parsed_note(client, db, spend_token):
    r = client.post("/v1/spend-notes", json=body(), headers=hdr(spend_token))
    assert r.status_code == 200 and r.json()["stored"] and r.json()["parse_status"] == "parsed"
    row = db.execute("SELECT * FROM spend_notes").fetchone()
    assert row["amount"] == 19.10 and row["currency"] == "AUD" and row["noted_at"] == "2026-12-19T09:55:00Z"
    assert row["status"] == "pending" and row["description"] == "weekly shop"


def test_unknown_format_is_stored_unparsed(client, db, spend_token):
    r = client.post("/v1/spend-notes", json=body(bank="wise", notification_text="Something we cannot read"),
                    headers=hdr(spend_token))
    assert r.status_code == 200 and r.json()["parse_status"] == "unparsed"
    row = db.execute("SELECT * FROM spend_notes").fetchone()
    assert row["amount"] is None and row["notification_text"] == "Something we cannot read"


def test_missing_or_bad_noted_at_falls_back(client, db, spend_token):
    client.post("/v1/spend-notes", json=body(noted_at="yesterday-ish"), headers=hdr(spend_token))
    row = db.execute("SELECT noted_at, received_at FROM spend_notes").fetchone()
    assert row["noted_at"] == row["received_at"]


def test_notification_body_alias(client, db, spend_token):
    b = body()
    b["notification_body"] = b.pop("notification_text")
    client.post("/v1/spend-notes", json=b, headers=hdr(spend_token))
    assert db.execute("SELECT parse_status FROM spend_notes").fetchone()[0] == "parsed"


def test_resend_is_not_duplicated(client, db, spend_token):
    client.post("/v1/spend-notes", json=body(), headers=hdr(spend_token))
    r = client.post("/v1/spend-notes", json=body(), headers=hdr(spend_token))
    assert r.status_code == 200 and r.json()["stored"] is False
    assert db.execute("SELECT COUNT(*) FROM spend_notes").fetchone()[0] == 1


def test_validation(client, spend_token):
    assert client.post("/v1/spend-notes", json=body(description=""), headers=hdr(spend_token)).status_code == 422
    assert client.post("/v1/spend-notes", json=body(bank="Bad Bank!"), headers=hdr(spend_token)).status_code == 422
    assert client.post("/v1/spend-notes", content=b"nope", headers=hdr(spend_token)).status_code == 400


def test_auth_and_scope(client, db, spend_token):
    assert client.post("/v1/spend-notes", json=body()).status_code == 401
    assert client.post("/v1/spend-notes", json=body(), headers=hdr("tnd_deadbeef_x" * 3)).status_code == 401
    _, dev = tokens.issue_token(db, "phone", ["phone-1"])
    db.commit()
    assert client.post("/v1/spend-notes", json=body(), headers=hdr(dev)).status_code == 401
    # and the spend token does not open device events
    assert client.post("/v1/device-events", json={"schemaVersion": 1, "items": []}, headers=hdr(spend_token)).status_code == 401


def test_shared_phone_token_is_accepted(client, db):
    from config.settings import settings
    with patch.object(settings, "phone_token", "phone-secret-123"), patch.object(settings, "upload_token", "owner-secret-456"):
        assert client.post("/v1/spend-notes", json=body(), headers=hdr("phone-secret-123")).status_code == 200
        assert client.post("/v1/spend-notes", json=body(description="b"), headers=hdr("owner-secret-456")).status_code == 200
        assert client.post("/v1/spend-notes", json=body(description="c"), headers=hdr("wrong")).status_code == 401
    assert {r[0] for r in db.execute("SELECT DISTINCT token_id FROM spend_notes")} == {"phone"}


def test_parse_commbank_credit():
    p = parse_notification("commbank", "CommBank", "You\u2019ve been paid $588.48 into your account ending 2275.")
    assert (p.status, p.amount, p.currency, p.merchant, p.direction) == ("parsed", 588.48, "AUD", None, "credit")
    assert parse_notification("commbank", "", "You've been paid $45.00 into your account ending 2275.").direction == "credit"
    assert parse_notification("commbank", "", COLES).direction == "spend"


def test_credit_note_is_stored_with_its_direction(client, db, spend_token):
    r = client.post("/v1/spend-notes", json=body(notification_text="You've been paid $45.00 into your account ending 2275.",
                                                 description="reimburse for cider"), headers=hdr(spend_token))
    assert r.json()["parse_status"] == "parsed"
    row = db.execute("SELECT amount, direction FROM spend_notes").fetchone()
    assert (row["amount"], row["direction"]) == (45.0, "credit")


def test_wise_split_balance_merchant_stops_at_the_name():
    from spend_notes.parse import parse_notification
    p = parse_notification("wise", "Card payment", "37.39 USD spent at Hostelworld. That used 57.96 AUD and 0.01 USD. Want to split this bill? Tap to get started.")
    assert (p.amount, p.currency, p.merchant) == (37.39, "USD", "Hostelworld")
    assert parse_notification("wise", "Card payment", "9.80 AUD spent at St. Ali.").merchant == "St. Ali"
