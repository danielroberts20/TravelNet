"""POST /v1/device-events: validation, per-item rejection, idempotency, size limits, clock skew, token auth, rate limit.

Runs the real router in a tiny app on an in-memory database. Plan: docs travelnet/reference/endpoints.md (device events).
"""
import logging
import sqlite3
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from slowapi import _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded

import config.general as cfg
from database.device_events import derived, table as raw, tokens
from device_events import router as dev_router

REPO = Path(__file__).resolve().parents[2]
ROUTE = "/v1/device-events"


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def battery(id_=None, **over):
    id_ = id_ or str(uuid.uuid4()).upper()          # Swift writes UUIDs in upper case
    now = datetime.now(timezone.utc)
    payload = {"id": id_, "deviceID": "watch-1", "userID": None, "deviceKind": "watch", "level": 0.42,
               "chargingState": "unplugged", "isLowPowerMode": None, "recordedAt": iso(now - timedelta(minutes=1))}
    payload.update(over.pop("payload", {}))
    item = {"type": "battery", "id": id_, "createdAt": iso(now), "payload": payload, "attemptCount": 3, "lastError": None}
    item.update(over)
    return item


def heartbeat(id_=None, **over):
    id_ = id_ or str(uuid.uuid4()).upper()
    now = datetime.now(timezone.utc)
    payload = {"id": id_, "deviceID": "phone-1", "userID": None, "sentAt": iso(now), "lastSyncAt": None,
               "permissionStatus": "granted", "isWatchLinked": True, "appVersion": "1.0 (7)"}
    payload.update(over.pop("payload", {}))
    item = {"type": "heartbeat", "id": id_, "createdAt": iso(now), "payload": payload}
    item.update(over)
    return item


def batch(*items, **extra):
    return {"schemaVersion": 1, "items": list(items), **extra}


@pytest.fixture
def db():
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.row_factory = sqlite3.Row
    raw.init_schema(conn)
    tokens.init_schema(conn)
    derived.init_schema(conn)
    with patch("device_events.router.get_conn", lambda: conn):
        yield conn


@pytest.fixture
def token(db):
    token_id, plain = tokens.issue_token(db, "test phone", ["watch-1", "phone-1"])
    db.commit()
    return token_id, plain


@pytest.fixture
def client(db, token):
    app = FastAPI()
    app.state.limiter = dev_router.limiter
    app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)
    app.include_router(dev_router.router, prefix=ROUTE)
    dev_router.limiter.reset()
    c = TestClient(app)
    c.headers.update({"Authorization": f"Bearer {token[1]}"})
    yield c
    dev_router.limiter.reset()


def count(db, table):
    return db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


# --- the happy path ------------------------------------------------------------------------------------------------

def test_stores_a_battery_sample_and_a_heartbeat(client, db, token):
    b, h = battery(), heartbeat()
    r = client.post(ROUTE, json=batch(b, h))
    assert r.status_code == 200
    body = r.json()
    assert body["accepted"] == [b["id"], h["id"]]          # echoed exactly as sent (upper case)
    assert body["rejected"] == [] and body["duplicates"] == 0 and body["schemaVersion"] == 1
    row = db.execute("SELECT * FROM device_battery_samples").fetchone()
    assert row["id"] == b["id"].lower() and row["device_kind"] == "watch" and row["level"] == 0.42
    assert row["token_id"] == token[0] and row["clock_skew"] == 0 and row["received_at"].endswith("Z")
    assert row["user_id"] is None and row["is_low_power_mode"] is None
    hb = db.execute("SELECT * FROM device_heartbeats").fetchone()
    assert hb["is_watch_linked"] == 1 and hb["app_version"] == "1.0 (7)" and hb["last_sync_at"] is None


def test_extra_fields_are_ignored_and_an_empty_batch_is_fine(client, db):
    assert client.post(ROUTE, json=batch()).json()["accepted"] == []
    b = battery()
    b["payload"]["somethingNew"] = {"x": 1}
    assert client.post(ROUTE, json=batch(b)).json()["accepted"] == [b["id"]]


def test_offsets_are_converted_to_utc_and_isLowPowerMode_is_stored(client, db):
    b = battery(payload={"recordedAt": "2026-12-19T15:44:36+11:00", "deviceKind": "phone", "isLowPowerMode": True})
    assert client.post(ROUTE, json=batch(b)).json()["rejected"] == []
    row = db.execute("SELECT recorded_at, is_low_power_mode FROM device_battery_samples").fetchone()
    assert (row["recorded_at"], row["is_low_power_mode"]) == ("2026-12-19T04:44:36Z", 1)


# --- idempotency ---------------------------------------------------------------------------------------------------

def test_resending_a_batch_is_accepted_again_and_stores_nothing_new(client, db):
    b = batch(battery(), heartbeat())
    first = client.post(ROUTE, json=b).json()
    second = client.post(ROUTE, json=b)
    assert second.status_code == 200
    assert second.json()["accepted"] == first["accepted"] and second.json()["duplicates"] == 2
    assert count(db, "device_battery_samples") == 1 and count(db, "device_heartbeats") == 1


def test_resend_keeps_the_original_row(client, db):
    b = battery()
    client.post(ROUTE, json=batch(b))
    first = tuple(db.execute("SELECT level, received_at FROM device_battery_samples").fetchone())
    b["payload"]["level"] = 0.99                           # same id, different content: the first copy wins
    assert client.post(ROUTE, json=batch(b)).json()["accepted"] == [b["id"]]
    assert tuple(db.execute("SELECT level, received_at FROM device_battery_samples").fetchone()) == first


def test_the_same_id_twice_in_one_batch_is_stored_once(client, db):
    b = battery()
    body = client.post(ROUTE, json=batch(b, b)).json()
    assert body["accepted"] == [b["id"]] and count(db, "device_battery_samples") == 1


def test_a_partly_new_batch_stores_only_the_new_items(client, db):
    old = battery()
    client.post(ROUTE, json=batch(old))
    new = battery()
    body = client.post(ROUTE, json=batch(old, new)).json()
    assert body["accepted"] == [old["id"], new["id"]] and body["duplicates"] == 1
    assert count(db, "device_battery_samples") == 2


# --- per-item rejection --------------------------------------------------------------------------------------------

BAD = {
    "level_high": (lambda: battery(payload={"level": 1.5}), "invalid_field", "payload.level"),
    "level_negative": (lambda: battery(payload={"level": -0.1}), "invalid_field", "payload.level"),
    "level_string": (lambda: battery(payload={"level": "0.5"}), "invalid_field", "payload.level"),
    "level_bool": (lambda: battery(payload={"level": True}), "invalid_field", "payload.level"),
    "level_missing": (lambda: battery(payload={"level": None}), "missing_field", "payload.level"),
    "kind": (lambda: battery(payload={"deviceKind": "tablet"}), "invalid_field", "payload.deviceKind"),
    "charging": (lambda: battery(payload={"chargingState": "plugged"}), "invalid_field", "payload.chargingState"),
    "low_power_not_bool": (lambda: battery(payload={"isLowPowerMode": "yes"}), "invalid_field", "payload.isLowPowerMode"),
    "device_id_empty": (lambda: battery(payload={"deviceID": ""}), "invalid_field", "payload.deviceID"),
    "device_id_missing": (lambda: battery(payload={"deviceID": None}), "missing_field", "payload.deviceID"),
    "device_id_too_long": (lambda: battery(payload={"deviceID": "x" * 129}), "invalid_field", "payload.deviceID"),
    "time_no_zone": (lambda: battery(payload={"recordedAt": "2026-12-19T04:44:36"}), "invalid_field", "payload.recordedAt"),
    "time_garbage": (lambda: battery(payload={"recordedAt": "yesterday"}), "invalid_field", "payload.recordedAt"),
    "time_year_1": (lambda: battery(payload={"recordedAt": "0001-01-01T00:00:00Z"}), "invalid_field", "payload.recordedAt"),
    "time_number": (lambda: battery(payload={"recordedAt": 1766119476}), "invalid_field", "payload.recordedAt"),
    "created_at": (lambda: battery(createdAt="nope"), "invalid_field", "createdAt"),
    "type_unknown": (lambda: battery(type="gps"), "unknown_type", "type"),
    "type_missing": (lambda: {k: v for k, v in battery().items() if k != "type"}, "unknown_type", "type"),
    "id_not_uuid": (lambda: battery(id="123"), "invalid_id", "id"),
    "id_missing": (lambda: {k: v for k, v in battery().items() if k != "id"}, "invalid_id", "id"),
    "payload_id_differs": (lambda: battery(payload={"id": str(uuid.uuid4())}), "id_mismatch", "payload.id"),
    "payload_missing": (lambda: {**battery(), "payload": None}, "missing_field", "payload"),
    "not_an_object": (lambda: "battery", "invalid_item", None),
    "hb_permission": (lambda: heartbeat(payload={"permissionStatus": "maybe"}), "invalid_field", "payload.permissionStatus"),
    "hb_watch_linked_missing": (lambda: heartbeat(payload={"isWatchLinked": None}), "missing_field", "payload.isWatchLinked"),
    "hb_watch_linked_string": (lambda: heartbeat(payload={"isWatchLinked": "true"}), "invalid_field", "payload.isWatchLinked"),
    "hb_app_version": (lambda: heartbeat(payload={"appVersion": ""}), "invalid_field", "payload.appVersion"),
    "hb_last_sync_bad": (lambda: heartbeat(payload={"lastSyncAt": "soon"}), "invalid_field", "payload.lastSyncAt"),
    "hb_sent_at_missing": (lambda: heartbeat(payload={"sentAt": None}), "missing_field", "payload.sentAt"),
}


@pytest.mark.parametrize("name", list(BAD))
def test_a_bad_item_is_rejected_with_a_reason_and_the_good_ones_are_stored(client, db, name):
    make, reason, field = BAD[name]
    good1, bad, good2 = battery(), make(), heartbeat()
    r = client.post(ROUTE, json=batch(good1, bad, good2))
    assert r.status_code == 200
    body = r.json()
    assert body["accepted"] == [good1["id"], good2["id"]]
    assert len(body["rejected"]) == 1
    rej = body["rejected"][0]
    assert (rej["index"], rej["reason"], rej.get("field")) == (1, reason, field)
    assert rej["detail"]
    assert rej["id"] == (bad.get("id") if isinstance(bad, dict) and isinstance(bad.get("id"), str) else None)
    assert count(db, "device_battery_samples") == 1 and count(db, "device_heartbeats") == 1


def test_every_reason_code_the_docs_promise_is_exercised():
    assert {r for _, r, _ in BAD.values()} == {"invalid_field", "missing_field", "unknown_type", "invalid_id",
                                                 "id_mismatch", "invalid_item"}


# --- a token uploads only for its own devices ----------------------------------------------------------------------

def test_an_item_for_a_device_outside_the_tokens_set_is_rejected_and_the_rest_stored(client, db):
    ok1, stranger, ok2 = battery(), battery(payload={"deviceID": "someone-elses-watch"}), heartbeat()
    body = client.post(ROUTE, json=batch(ok1, stranger, ok2)).json()
    assert body["accepted"] == [ok1["id"], ok2["id"]]
    rej = body["rejected"][0]
    assert (rej["index"], rej["reason"], rej["field"], rej["id"]) == (1, "device_not_allowed", "payload.deviceID", stranger["id"])
    assert db.execute("SELECT COUNT(*) FROM device_battery_samples WHERE device_id = 'someone-elses-watch'").fetchone()[0] == 0


def test_the_device_check_applies_to_heartbeats_and_is_exact(client, db):
    body = client.post(ROUTE, json=batch(heartbeat(payload={"deviceID": "PHONE-1"}),     # case differs: not allowed
                                         heartbeat(payload={"deviceID": "phone-1 "}))).json()   # trailing space: not allowed
    assert body["accepted"] == [] and [r["reason"] for r in body["rejected"]] == ["device_not_allowed"] * 2


def test_allowing_another_device_takes_effect_at_once(client, db, token):
    new = battery(payload={"deviceID": "new-watch"})
    assert client.post(ROUTE, json=batch(new)).json()["rejected"][0]["reason"] == "device_not_allowed"
    assert tokens.allow_device(db, token[0], "new-watch")
    assert client.post(ROUTE, json=batch(new)).json()["accepted"] == [new["id"]]


def test_a_second_token_cannot_borrow_the_first_ones_devices(client, db):
    _, other = tokens.issue_token(db, "other phone", ["other-phone"])
    r = client.post(ROUTE, json=batch(battery(), heartbeat(payload={"deviceID": "other-phone"})),
                    headers={"Authorization": f"Bearer {other}"}).json()
    assert [x["reason"] for x in r["rejected"]] == ["device_not_allowed"] and len(r["accepted"]) == 1


def test_all_items_bad_is_still_a_200_with_nothing_accepted(client, db):
    body = client.post(ROUTE, json=batch(battery(payload={"level": 9}), "x")).json()
    assert body["accepted"] == [] and [r["index"] for r in body["rejected"]] == [0, 1]


def test_a_rejected_item_is_not_stored_even_if_it_is_resent(client, db):
    bad = battery(payload={"level": 9})
    client.post(ROUTE, json=batch(bad))
    assert client.post(ROUTE, json=batch(bad)).json()["rejected"][0]["reason"] == "invalid_field"
    assert count(db, "device_battery_samples") == 0


def test_storage_refusal_is_not_mistaken_for_a_duplicate(db):
    """INSERT OR IGNORE silently skips CHECK failures. A record that slipped past validation must come back rejected."""
    from device_events.schema import ParsedItem
    bad = raw.BatteryRecord(id="a" * 8 + "-0000-0000-0000-" + "b" * 12, device_id="w", device_kind="watch", level=5.0,
                            charging_state="unplugged", recorded_at="2026-12-19T00:00:00Z",
                            created_at="2026-12-19T00:00:00Z", received_at="2026-12-19T00:00:00Z")
    ok, refused, dupes = dev_router.store_items(db, [ParsedItem(0, bad.id, "battery", bad, datetime.now(timezone.utc))])
    assert ok == [] and dupes == 0 and refused[0][1].reason == "storage_refused"


# --- whole-batch errors --------------------------------------------------------------------------------------------

@pytest.mark.parametrize("body,status,code", [
    ({"items": []}, 400, "missing_schema_version"),
    ({"schemaVersion": 2, "items": []}, 400, "unsupported_schema_version"),
    ({"schemaVersion": "1", "items": []}, 400, "unsupported_schema_version"),
    ({"schemaVersion": True, "items": []}, 400, "unsupported_schema_version"),
    ({"schemaVersion": 1}, 400, "invalid_batch"),
    ({"schemaVersion": 1, "items": {"a": 1}}, 400, "invalid_batch"),
    ({"schemaVersion": 1, "items": [], "sentAt": "tomorrow"}, 400, "invalid_batch"),
    ([battery()], 400, "invalid_batch"),                   # the old contract: a bare array
])
def test_a_bad_envelope_refuses_the_whole_batch(client, db, body, status, code):
    r = client.post(ROUTE, json=body)
    assert (r.status_code, r.json()["error"]) == (status, code)
    assert count(db, "device_battery_samples") == 0


def test_the_unsupported_version_reply_lists_what_is_supported(client):
    assert client.post(ROUTE, json={"schemaVersion": 9, "items": []}).json()["supported"] == [1]


def test_invalid_json_is_400(client):
    r = client.post(ROUTE, content=b"{nope", headers={"Content-Type": "application/json"})
    assert (r.status_code, r.json()["error"]) == (400, "invalid_json")
    assert client.post(ROUTE, content=b"\xff\xfe").json()["error"] == "invalid_json"


# --- size limits ---------------------------------------------------------------------------------------------------

def test_exactly_the_item_limit_is_accepted_and_one_more_is_413(client, db):
    n = cfg.DEVICE_EVENTS_MAX_ITEMS
    assert n == 200
    assert client.post(ROUTE, json=batch(*[battery() for _ in range(n)])).status_code == 200
    assert count(db, "device_battery_samples") == n
    r = client.post(ROUTE, json=batch(*[battery() for _ in range(n + 1)]))
    assert r.status_code == 413
    assert r.json()["error"] == "too_many_items" and r.json()["maxItems"] == n
    assert count(db, "device_battery_samples") == n          # nothing from the oversize batch


def test_a_body_over_the_byte_limit_is_413_whether_or_not_it_declares_its_length(client, db):
    assert cfg.DEVICE_EVENTS_MAX_BYTES == 256 * 1024
    big = batch(battery(payload={"deviceID": "d"}), padding="x" * (cfg.DEVICE_EVENTS_MAX_BYTES + 10))
    r = client.post(ROUTE, json=big)
    assert (r.status_code, r.json()["error"], r.json()["maxBytes"]) == (413, "body_too_large", 256 * 1024)

    def chunks():                                           # chunked: no Content-Length, so the stream is what is counted
        for _ in range(3):
            yield b"x" * (100 * 1024)
    r = client.post(ROUTE, content=chunks(), headers={"Content-Type": "application/json"})
    assert (r.status_code, r.json()["error"]) == (413, "body_too_large")
    assert count(db, "device_battery_samples") == 0


def test_the_limits_come_from_editable_config(client, db):
    with patch.object(cfg, "DEVICE_EVENTS_MAX_ITEMS", 2):
        assert client.post(ROUTE, json=batch(battery(), battery(), battery())).status_code == 413
        assert client.post(ROUTE, json=batch(battery(), battery())).status_code == 200


# --- clock skew ----------------------------------------------------------------------------------------------------

def test_a_batch_whose_own_clock_is_far_off_is_flagged(client, db):
    sent = iso(datetime.now(timezone.utc) + timedelta(hours=1))
    body = client.post(ROUTE, json=batch(battery(), heartbeat(), sentAt=sent)).json()
    assert 3500 < body["clockSkewSeconds"] < 3700
    rows = db.execute("SELECT clock_skew, skew_seconds FROM device_battery_samples UNION ALL "
                      "SELECT clock_skew, skew_seconds FROM device_heartbeats").fetchall()
    assert [r["clock_skew"] for r in rows] == [1, 1] and all(3500 < r["skew_seconds"] < 3700 for r in rows)


def test_a_batch_with_a_good_clock_is_not_flagged_even_when_the_events_are_old(client, db):
    now = datetime.now(timezone.utc)
    old = battery(payload={"recordedAt": iso(now - timedelta(days=2))})      # delivered late after being offline
    body = client.post(ROUTE, json=batch(old, sentAt=iso(now - timedelta(seconds=20)))).json()
    assert abs(body["clockSkewSeconds"] - (-20)) < 5
    assert db.execute("SELECT clock_skew FROM device_battery_samples").fetchone()[0] == 0


def test_without_a_batch_time_only_a_future_event_is_flagged(client, db):
    now = datetime.now(timezone.utc)
    future = battery(payload={"recordedAt": iso(now + timedelta(hours=3))})
    late = battery(payload={"recordedAt": iso(now - timedelta(days=3))})
    body = client.post(ROUTE, json=batch(future, late)).json()
    assert body["clockSkewSeconds"] is None
    flags = {r["id"]: r["clock_skew"] for r in db.execute("SELECT id, clock_skew FROM device_battery_samples")}
    assert flags == {future["id"].lower(): 1, late["id"].lower(): 0}


def test_the_skew_tolerance_is_editable(client, db):
    sent = iso(datetime.now(timezone.utc) + timedelta(seconds=120))
    with patch.object(cfg, "DEVICE_CLOCK_SKEW_SECONDS", 60):
        client.post(ROUTE, json=batch(battery(), sentAt=sent))
    assert db.execute("SELECT clock_skew FROM device_battery_samples").fetchone()[0] == 1


def test_skewed_items_are_still_stored(client, db):
    client.post(ROUTE, json=batch(battery(), sentAt=iso(datetime.now(timezone.utc) - timedelta(days=1))))
    assert count(db, "device_battery_samples") == 1


# --- tokens --------------------------------------------------------------------------------------------------------

def test_no_token_or_a_malformed_header_is_401(client, db):
    c = TestClient(client.app)
    for headers in ({}, {"Authorization": "Bearer"}, {"Authorization": "Bearer "}, {"Authorization": "Token abc"},
                    {"Authorization": "tnd_aaaaaaaa_xxxxxxxxxxxxxxxxxxxxxxxx"}, {"Authorization": "Bearer nonsense"}):
        assert c.post(ROUTE, json=batch(battery()), headers=headers).status_code == 401
    assert count(db, "device_battery_samples") == 0


def test_a_wrong_secret_with_a_real_id_is_401(client, db, token):
    forged = f"tnd_{token[0]}_{'A' * 43}"
    assert client.post(ROUTE, json=batch(battery()), headers={"Authorization": f"Bearer {forged}"}).status_code == 401


def test_the_owner_token_does_not_open_this_route(client, db):
    with patch("auth.settings") as s:
        s.upload_token = "owner-token"
        r = client.post(ROUTE, json=batch(battery()), headers={"Authorization": "Bearer owner-token"})
    assert r.status_code == 401


def test_a_revoked_token_stops_working_at_once(client, db, token):
    assert client.post(ROUTE, json=batch(battery())).status_code == 200
    tokens.revoke_token(db, token[0])
    r = client.post(ROUTE, json=batch(battery()))
    assert r.status_code == 401
    assert count(db, "device_battery_samples") == 1


def test_auth_is_checked_before_the_body_is_read(client, db):
    c = TestClient(client.app)
    r = c.post(ROUTE, content=b"x" * (cfg.DEVICE_EVENTS_MAX_BYTES + 1))     # would be 413 if the body were read first
    assert r.status_code == 401


def test_a_good_request_records_last_seen(client, db, token):
    assert db.execute("SELECT last_seen_at FROM device_tokens").fetchone()[0] is None
    client.post(ROUTE, json=batch())
    assert db.execute("SELECT last_seen_at FROM device_tokens").fetchone()[0].endswith("Z")


def test_a_failed_auth_does_not_touch_last_seen(client, db):
    TestClient(client.app).post(ROUTE, json=batch(), headers={"Authorization": "Bearer nope"})
    assert db.execute("SELECT last_seen_at FROM device_tokens").fetchone()[0] is None


def test_tokens_and_payloads_never_reach_the_log(client, db, token, caplog):
    caplog.set_level(logging.DEBUG)
    b = battery(payload={"deviceID": "SECRET-DEVICE-NAME"})
    client.post(ROUTE, json=batch(b))
    client.post(ROUTE, json=batch(b), headers={"Authorization": "Bearer tnd_deadbeef_" + "z" * 30})
    text = "\n".join(r.getMessage() for r in caplog.records)
    assert token[1] not in text and "SECRET-DEVICE-NAME" not in text and "deadbeef" not in text
    assert f"token={token[0]}" in text


# --- rate limit, server errors, wiring -----------------------------------------------------------------------------

def test_the_route_is_rate_limited(client, db):
    with patch.object(cfg, "DEVICE_EVENTS_RATE_LIMIT", "3/minute"):
        statuses = [client.post(ROUTE, json=batch()).status_code for _ in range(5)]
    assert statuses == [200, 200, 200, 429, 429]


def test_a_busy_database_is_503_so_the_app_retries(client, db):
    with patch("device_events.router.store_items", side_effect=sqlite3.OperationalError("database is locked")):
        r = client.post(ROUTE, json=batch(battery()))
    assert r.status_code == 503 and r.json()["error"] == "database_unavailable" and r.headers["Retry-After"] == "30"


def test_a_failing_token_lookup_is_503_not_401(client, db):
    with patch("device_events.router.verify_token", side_effect=sqlite3.OperationalError("locked")):
        assert client.post(ROUTE, json=batch()).status_code == 503


def test_the_path_is_on_the_internet_allowlist_and_nothing_wider():
    from middleware import _api_path_allowed
    assert _api_path_allowed("/v1/device-events") and _api_path_allowed("/v1/device-events/")
    assert not _api_path_allowed("/v1/device-events/x") and not _api_path_allowed("/v1")
    assert "/v1/device-events" not in cfg.PUBLIC_ALLOWED_PREFIXES


def test_the_filter_lets_the_route_through_on_the_api_host_and_not_on_the_public_host(client):
    from middleware import PublicPathFilterMiddleware
    client.app.add_middleware(PublicPathFilterMiddleware)
    c = TestClient(client.app)
    c.headers.update(client.headers)
    assert c.post(ROUTE, json=batch(), headers={"host": "api.travelnet.dev"}).status_code == 200
    assert c.post(ROUTE, json=batch(), headers={"host": "public.travelnet.dev"}).status_code == 403


def test_main_mounts_the_router_and_the_tables_are_registered():
    app = REPO / "server" / "app"
    main = (app / "main.py").read_text()
    assert "from device_events.router import router as device_events_router" in main
    assert 'app.include_router(device_events_router, prefix="/v1/device-events")' in main
    setup = (app / "database" / "setup.py").read_text()
    for name in ("device_events_table", "device_tokens_table", "device_derived_table"):
        assert f"    {name}," in setup, name


# --- the optional `source` field (schema version 5) --------------------------------------------------------------

SOURCES = ("foreground", "background", "manual", "watch-relay")


def _sources(db, table):
    return {r["id"]: r["source"] for r in db.execute(f"SELECT id, source FROM {table}")}


def test_each_valid_source_is_stored_on_both_tables(client, db):
    items = [battery(source=s, payload={"deviceID": "watch-1"}) for s in SOURCES[:2]] + \
            [heartbeat(source=s) for s in SOURCES[2:]]
    body = client.post(ROUTE, json=batch(*items)).json()
    assert len(body["accepted"]) == 4 and body["rejected"] == []
    assert sorted(_sources(db, "device_battery_samples").values()) == ["background", "foreground"]
    assert sorted(_sources(db, "device_heartbeats").values()) == ["manual", "watch-relay"]


def test_absent_or_null_source_is_stored_as_null_and_nothing_is_rejected(client, db):
    absent, explicit_null = battery(), battery(source=None)
    body = client.post(ROUTE, json=batch(absent, explicit_null)).json()
    assert len(body["accepted"]) == 2 and body["rejected"] == []
    assert set(_sources(db, "device_battery_samples").values()) == {None}


@pytest.mark.parametrize("bad", ["Background", "", "bg", "background ", 5, True, ["background"], {"a": 1}])
def test_an_invalid_source_is_rejected_per_item_and_the_rest_is_stored(client, db, bad):
    ok1, wrong, ok2 = battery(), battery(source=bad), heartbeat(source="manual")
    body = client.post(ROUTE, json=batch(ok1, wrong, ok2)).json()
    assert body["accepted"] == [ok1["id"], ok2["id"]]
    rej = body["rejected"][0]
    assert (rej["index"], rej["reason"], rej["field"], rej["id"]) == (1, "invalid_field", "source", wrong["id"])
    assert db.execute("SELECT COUNT(*) FROM device_battery_samples").fetchone()[0] == 1


def test_a_resend_with_a_source_is_a_duplicate_and_keeps_the_stored_value(client, db):
    item = battery(source="background")
    assert client.post(ROUTE, json=batch(item)).json()["accepted"] == [item["id"]]
    again = {**item, "source": "manual"}                       # same id, a different source: first write wins
    body = client.post(ROUTE, json=batch(again)).json()
    assert body["accepted"] == [item["id"]] and body["duplicates"] == 1
    assert list(_sources(db, "device_battery_samples").values()) == ["background"]


def test_other_unknown_item_fields_are_still_ignored(client, db):
    item = battery(source="manual", sentFrom="somewhere", attemptCount=9)
    body = client.post(ROUTE, json=batch(item)).json()
    assert body["accepted"] == [item["id"]] and body["rejected"] == []


def test_source_rejection_is_not_a_storage_refusal(client, db):
    body = client.post(ROUTE, json=batch(battery(source="nope"))).json()
    assert [r["reason"] for r in body["rejected"]] == ["invalid_field"]


def test_existing_tables_gain_the_source_column_once_and_keep_their_rows():
    old = sqlite3.connect(":memory:")
    old.row_factory = sqlite3.Row
    # the tables exactly as the first deploy created them: no source column
    old.execute(raw.BATTERY_SCHEMA)
    old.execute(raw.HEARTBEAT_SCHEMA)
    old.execute("""INSERT INTO device_battery_samples (id, device_id, device_kind, level, charging_state, recorded_at,
                   created_at, received_at) VALUES ('old', 'phone-1', 'phone', 0.5, 'unplugged', 't', 't', 't')""")
    cols = lambda t: [r[1] for r in old.execute(f"PRAGMA table_info({t})")]
    assert "source" not in cols("device_battery_samples")             # the CREATE does not declare it
    raw.init_schema(old)
    raw.init_schema(old)                                                # running it twice changes nothing
    assert cols("device_battery_samples").count("source") == 1 and cols("device_heartbeats").count("source") == 1
    assert old.execute("SELECT source FROM device_battery_samples WHERE id = 'old'").fetchone()[0] is None
    with pytest.raises(sqlite3.IntegrityError):                          # the CHECK came with the new column
        old.execute("UPDATE device_battery_samples SET source = 'bogus' WHERE id = 'old'")
