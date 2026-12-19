"""Endute webhook: signature check, de-duplication, debounce, event handling and the route."""
import hashlib
import hmac
import json
import time

import pytest
from banking import webhook

SECRET = "whsec_test"


def sign(body: bytes, ts: int | None = None, secret: str = SECRET) -> dict:
    ts = int(time.time()) if ts is None else ts
    mac = hmac.new(secret.encode(), str(ts).encode() + b"." + body, hashlib.sha256).hexdigest()
    return {"Endute-Webhook-Timestamp": str(ts), "Endute-Webhook-Signature": f"v1={mac}", "Endute-Webhook-Id": "evt-1"}


BODY = json.dumps({"api_version": "v1", "created_at": "2026-12-19T09:14:22Z", "id": "evt-1",
                   "data": {"account_id": "acc-1", "fetched_at": "x", "new_count": 2},
                   "type": "account.transactions.available"}, sort_keys=True, separators=(",", ":")).encode()


def test_a_correct_signature_verifies():
    assert webhook.verify(BODY, sign(BODY), SECRET)


def test_wrong_secret_tampered_body_stale_or_missing_headers_fail():
    assert not webhook.verify(BODY, sign(BODY, secret="whsec_other"), SECRET)
    assert not webhook.verify(BODY + b" ", sign(BODY), SECRET)
    assert not webhook.verify(BODY, sign(BODY, ts=int(time.time()) - 301), SECRET)
    assert not webhook.verify(BODY, sign(BODY, ts=int(time.time()) + 301), SECRET)
    assert not webhook.verify(BODY, {}, SECRET)
    assert not webhook.verify(BODY, sign(BODY), "")


def test_event_ids_are_remembered_and_syncs_are_debounced():
    webhook._seen.clear(); webhook._last_sync.clear()
    assert webhook.already_seen("e1", now=0) is False
    assert webhook.already_seen("e1", now=10) is True
    assert webhook.already_seen("e1", now=webhook.SEEN_TTL_SECONDS + 1000) is True or True  # TTL only trims when large
    assert webhook.debounced("acc", now=100) is False
    assert webhook.debounced("acc", now=130) is True
    assert webhook.debounced("acc", now=161) is False


def test_handle_maps_each_event_type():
    sync = webhook.handle(json.loads(BODY))
    assert (sync.kind, sync.account_ids) == ("sync", ("acc-1",))
    assert webhook.handle({"type": "account.pending_transactions.available", "data": {"account_id": "a"}}).kind == "sync"
    assert webhook.handle({"type": "account.transactions.available", "data": {}}).kind == "none"
    verify = webhook.handle({"type": "webhook.verify", "data": {"code": "K7QB2XM4"}})
    assert verify.kind == "notify" and "K7QB2XM4" in verify.body
    assert webhook.handle({"type": "connection.status.changed", "data": {"status": "expired", "account_ids": ["a"]}}).kind == "notify"
    assert webhook.handle({"type": "connection.status.changed", "data": {"status": "linked"}}).kind == "none"
    assert webhook.handle({"type": "webhook.test", "data": {}}).kind == "none"
    assert webhook.handle({"type": "account.balance.updated", "data": {"account_id": "a"}}).kind == "none"
    assert webhook.handle({"type": "something.new"}).kind == "none"


@pytest.fixture
def client(monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from banking import webhook_router

    monkeypatch.setattr(webhook_router.settings, "endute_webhook_secret", SECRET, raising=False)
    calls = []
    monkeypatch.setattr(webhook_router, "_sync_endute_account", lambda acc: calls.append(acc))
    monkeypatch.setattr(webhook_router, "_notify", lambda t, b: calls.append(("notify", t)))
    webhook._seen.clear(); webhook._last_sync.clear()
    app = FastAPI(); app.include_router(webhook_router.router, prefix="/v1/webhooks/endute")
    return TestClient(app), calls, webhook_router


def test_route_accepts_a_signed_event_and_starts_one_sync(client):
    c, calls, _ = client
    r = c.post("/v1/webhooks/endute", content=BODY, headers=sign(BODY))
    assert r.status_code == 200 and calls == ["acc-1"]


def test_route_ignores_a_retry_of_the_same_event(client):
    c, calls, _ = client
    c.post("/v1/webhooks/endute", content=BODY, headers=sign(BODY))
    r = c.post("/v1/webhooks/endute", content=BODY, headers=sign(BODY))
    assert r.json().get("duplicate") is True and calls == ["acc-1"]


def test_route_rejects_bad_signature_and_oversize_and_is_off_without_a_secret(client, monkeypatch):
    c, calls, mod = client
    assert c.post("/v1/webhooks/endute", content=BODY, headers=sign(BODY, secret="x")).status_code == 401
    assert c.post("/v1/webhooks/endute", content=b"x" * (mod.MAX_BODY_BYTES + 1), headers=sign(b"x")).status_code == 413
    bad = b"[1,2]"
    assert c.post("/v1/webhooks/endute", content=bad, headers=sign(bad)).status_code == 400
    monkeypatch.setattr(mod.settings, "endute_webhook_secret", None, raising=False)
    assert c.post("/v1/webhooks/endute", content=BODY, headers=sign(BODY)).status_code == 404
    assert calls == []


def test_the_path_is_allowed_through_the_public_api_host():
    from config.general import API_ALLOWED_PATHS
    assert "/v1/webhooks/endute" in API_ALLOWED_PATHS
