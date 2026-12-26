"""Narrow tokens (docs plans/NARROW_TOKENS.md): each caller's token opens only its routes; the owner token opens all.

Covers the guards in auth.py, which guard every route of the real app carries, the switch-over log, the narrow internet
allowlist log, the hex form of PUBLIC_LOCATION_KEY, and scripts/token_setup.py.
"""
import importlib.util
import logging
import stat
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from fastapi import Depends, FastAPI, HTTPException
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient

import auth
from auth import (require_health_token, require_phone_token, require_trevor_token, require_upload_token,
                  require_wake_token, require_watchdog_read)

OWNER, PHONE, HEALTH, WATCHDOG, TREVOR, COMPUTE = "owner-t", "phone-t", "health-t", "watchdog-t", "trevor-t", "compute-t"


def _settings(**over):
    base = dict(upload_token=OWNER, phone_token=PHONE, health_token=HEALTH, watchdog_token=WATCHDOG,
                trevor_api_key=TREVOR, compute_api_token=COMPUTE, admin_token="admin-t", overland_token="ov-t")
    base.update(over)
    return SimpleNamespace(**base)


@pytest.fixture(autouse=True)
def _fresh_logs():
    auth._switch_logged.clear()
    auth._names.clear()
    yield
    auth._switch_logged.clear()


# --- the guards, through a tiny app -------------------------------------------------------------------------------

GUARDS = {
    "/phone": require_phone_token,
    "/health": require_health_token,
    "/watchdog": require_watchdog_read,
    "/trevor": require_trevor_token,
    "/wake": require_wake_token,
    "/owner": require_upload_token,
}
ACCEPTS = {
    "/phone": {PHONE, OWNER},
    "/health": {HEALTH, OWNER},
    "/watchdog": {WATCHDOG, OWNER},
    "/trevor": {TREVOR, OWNER},
    "/wake": {COMPUTE, TREVOR, OWNER},
    "/owner": {OWNER},
}
ALL_TOKENS = [OWNER, PHONE, HEALTH, WATCHDOG, TREVOR, COMPUTE, "admin-t", "ov-t", "wrong"]


def _app():
    app = FastAPI()
    for path, guard in GUARDS.items():
        app.add_api_route(path, lambda: {"ok": True}, methods=["POST"], dependencies=[Depends(guard)])
    return app


@pytest.fixture
def client():
    with patch("auth.settings", _settings()):
        yield TestClient(_app())


@pytest.mark.parametrize("path", list(GUARDS))
@pytest.mark.parametrize("token", ALL_TOKENS)
def test_each_route_accepts_exactly_its_tokens(client, path, token):
    r = client.post(path, headers={"Authorization": f"Bearer {token}"})
    assert r.status_code == (200 if token in ACCEPTS[path] else 401)


@pytest.mark.parametrize("path", list(GUARDS))
def test_missing_or_malformed_header_is_refused(client, path):
    assert client.post(path).status_code == 401
    assert client.post(path, headers={"Authorization": OWNER}).status_code == 401  # no "Bearer"


@pytest.mark.parametrize("path,field", [("/phone", "phone_token"), ("/health", "health_token")])
@pytest.mark.parametrize("unset", [None, ""])
def test_an_unset_narrow_token_never_matches(path, field, unset):
    with patch("auth.settings", _settings(**{field: unset})):
        c = TestClient(_app())
        assert c.post(path, headers={"Authorization": "Bearer "}).status_code == 401
        assert c.post(path, headers={"Authorization": "Bearer None"}).status_code == 401
        assert c.post(path, headers={"Authorization": f"Bearer {OWNER}"}).status_code == 200


def test_no_token_configured_at_all_is_a_server_error():
    with patch("auth.settings", _settings(upload_token="", phone_token=None)):
        assert TestClient(_app()).post("/phone", headers={"Authorization": "Bearer x"}).status_code == 500


# --- the switch-over log -----------------------------------------------------------------------------------------

def test_owner_token_on_a_narrow_route_is_logged_once_an_hour_without_the_token(client, caplog):
    caplog.set_level(logging.INFO, logger="auth")
    for _ in range(3):
        client.post("/phone", headers={"Authorization": f"Bearer {OWNER}"})
    lines = [r.getMessage() for r in caplog.records if "token-switch" in r.getMessage()]
    assert len(lines) == 1
    assert "phone route POST /phone" in lines[0]
    assert OWNER not in caplog.text


def test_switch_log_names_the_internet_path(client, caplog):
    caplog.set_level(logging.INFO, logger="auth")
    client.post("/health", headers={"Authorization": f"Bearer {OWNER}", "CF-Connecting-IP": "203.0.113.9"})
    assert "internet (Cloudflare)" in caplog.text


def test_narrow_token_use_is_not_logged(client, caplog):
    caplog.set_level(logging.INFO, logger="auth")
    client.post("/phone", headers={"Authorization": f"Bearer {PHONE}"})
    assert "token-switch" not in caplog.text


def test_the_dashboard_using_the_owner_token_is_not_logged(client, caplog):
    caplog.set_level(logging.INFO, logger="auth")
    with patch("auth.socket.gethostbyaddr", return_value=("travelnet-dashboard.server_default", [], [])):
        client.post("/wake", headers={"Authorization": f"Bearer {OWNER}"})
    assert "token-switch" not in caplog.text


def test_a_container_is_named_in_the_log(client, caplog):
    caplog.set_level(logging.INFO, logger="auth")
    with patch("auth.socket.gethostbyaddr", return_value=("trevor.server_default", [], [])):
        client.post("/trevor", headers={"Authorization": f"Bearer {OWNER}"})
    assert "(trevor)" in caplog.text


# --- every route of the real app carries the right guard ----------------------------------------------------------

with patch("config.logging.configure_logging"):
    from main import app as real_app

PHONE_ROUTES = {
    ("POST", "/upload/shortcut"), ("POST", "/upload/location/shortcut"),
    ("POST", "/upload/transaction/cash"), ("POST", "/upload/transaction/commbank"),
    ("POST", "/upload/transaction/revolut"), ("POST", "/upload/transaction/wise"),
    ("POST", "/upload/journal/quick"), ("POST", "/upload/journal/export"),
    ("POST", "/upload/photos"), ("POST", "/upload/photos/file"), ("GET", "/upload/photos/cursor"),
    ("POST", "/metadata/display/message"), ("POST", "/metadata/deployment_tz"),
}
HEALTH_ROUTES = {("POST", "/upload/health/data"), ("POST", "/upload/health/mood"), ("POST", "/upload/health/workout"),
                 ("POST", "/upload/health/rebuild")}
WATCHDOG_ROUTES = {("GET", "/metadata/watchdog"), ("GET", "/metadata/readiness"), ("GET", "/metadata/system-status")}
TREVOR_ROUTES = {("POST", "/upload/journal/import"), ("GET", "/metadata/trevor-insights")}
WAKE_ROUTES = {("POST", "/compute/wake"), ("POST", "/compute/shutdown")}
OPEN_ROUTES = {
    ("GET", "/health"), ("GET", "/metadata/status"), ("GET", "/metadata/widget_status"),
    ("GET", "/public/location"), ("GET", "/public/stats"), ("GET", "/public/widget"),
    ("POST", "/internal/log/error"), ("POST", "/internal/log/important"),
    ("POST", "/internal/log/info"), ("POST", "/internal/log/warning"),
}


def _guards():
    def walk(d, out):
        for s in d.dependencies:
            if s.call is not None:
                out.add(getattr(s.call, "__name__", ""))
            walk(s, out)
    found = {}
    for r in real_app.routes:
        if isinstance(r, APIRoute):
            names = set()
            walk(r.dependant, names)
            g = {n for n in names if n.startswith(("require_", "verify_"))}
            for m in r.methods:
                found[(m, r.path)] = g
    return found


def test_every_route_has_exactly_the_planned_guard():
    expected = {}
    for routes, guard in [(PHONE_ROUTES, "require_phone_token"), (HEALTH_ROUTES, "require_health_token"),
                          (WATCHDOG_ROUTES, "require_watchdog_read"), (TREVOR_ROUTES, "require_trevor_token"),
                          (WAKE_ROUTES, "require_wake_token")]:
        for key in routes:
            expected[key] = {guard}
    narrow = set().union(*expected.values())
    problems = []
    for key, guards in sorted(_guards().items()):
        if key in expected:
            if guards != expected[key]:
                problems.append(f"{key}: {guards}, expected {expected[key]}")
        elif key in OPEN_ROUTES:
            if guards:
                problems.append(f"{key}: open route now guarded by {guards}; update the test and the plan")
        else:
            if not guards:
                problems.append(f"{key}: has no token check")
            if guards & narrow:
                problems.append(f"{key}: a narrow token reaches it ({guards & narrow})")
    assert not problems, "\n".join(problems)


def test_the_unguarded_label_place_route_is_gone():
    assert not any(path == "/metadata/label-place" for _, path in _guards())


def test_phone_and_health_tokens_cannot_reach_owner_routes():
    with patch("auth.settings", _settings()), patch("main.init_db"):
        c = TestClient(real_app)
        for token in (PHONE, HEALTH, WATCHDOG, TREVOR):
            h = {"Authorization": f"Bearer {token}"}
            assert c.get("/database/download", headers=h).status_code == 401
            assert c.get("/metadata/config", headers=h).status_code == 401
            assert c.get("/upload/journal/entries", headers=h).status_code == 401
            assert c.delete("/upload/photos/1", headers=h).status_code == 401


# --- the internet allowlist (phase 6) -------------------------------------------------------------------------------

def test_internet_reaches_only_the_allowlisted_routes_of_the_real_app():
    """Every allowlisted path is a real route; owner-only routes are refused from the internet; the phone's,
    Health Auto Export's, Overland's and the Watchdog heartbeat's routes all pass."""
    from config.general import API_ALLOWED_PATHS
    import middleware
    real = {path for _, path in _guards()}
    assert set(API_ALLOWED_PATHS) <= real, set(API_ALLOWED_PATHS) - real
    for path in ("/database/download", "/metadata/config", "/upload/journal/entries", "/upload/photos/1",
                 "/metadata/logs", "/compute/wake", "/upload/journal/import", "/metadata/watchdog"):
        assert not middleware._api_path_allowed(path), path
    for path in ("/upload/shortcut", "/upload/health/data", "/upload/photos/file", "/upload/location/overland",
                 "/upload/watchdog/heartbeat", "/metadata/status"):
        assert middleware._api_path_allowed(path), path


def test_internet_request_outside_the_list_is_refused():
    import middleware
    app = FastAPI()
    app.add_middleware(middleware.PublicPathFilterMiddleware)
    app.add_api_route("/upload/journal/entries", lambda: {}, methods=["GET"])
    app.add_api_route("/upload/shortcut", lambda: {}, methods=["POST"])
    c = TestClient(app)
    assert c.get("/upload/journal/entries", headers={"host": "api.travelnet.dev"}).status_code == 403
    assert c.post("/upload/shortcut", headers={"host": "api.travelnet.dev"}).status_code == 200
    assert c.get("/upload/journal/entries").status_code == 200  # LAN and tailnet are unaffected


def _refusal_app():
    import middleware
    middleware._refusal_logged.clear()
    middleware._refusal_window.update(start=0.0, used=0, suppressed=0)
    from fastapi import Depends
    from auth import require_phone_token
    app = FastAPI()
    app.add_middleware(middleware.PublicPathFilterMiddleware)
    app.add_api_route("/upload/shortcut", lambda: {}, methods=["POST"], dependencies=[Depends(require_phone_token)])
    app.add_api_route("/upload/journal/entries", lambda: {}, methods=["GET"])
    return middleware, TestClient(app)


def test_refusals_are_logged_once_without_the_token(caplog):
    caplog.set_level(logging.INFO, logger="middleware")
    middleware, c = _refusal_app()
    with patch("auth.settings", _settings()):
        for _ in range(3):
            assert c.post("/upload/shortcut", headers={"Authorization": "Bearer not-the-token"}).status_code == 401
        assert c.post("/upload/shortcut").status_code == 401
        assert c.post("/upload/shortcut", headers={"Authorization": f"Bearer {PHONE}"}).status_code == 200
        assert c.get("/upload/journal/entries", headers={"host": "api.travelnet.dev"}).status_code == 403
    lines = [(r.levelname, r.getMessage()) for r in caplog.records if r.getMessage().startswith("refused:")]
    assert len(lines) == 2
    assert lines[0][0] == "WARNING" and lines[0][1].startswith("refused: 401 POST /upload/shortcut from ")
    assert lines[0][1].endswith("(wrong token)")
    assert lines[1] == ("INFO", "refused: 403 GET /upload/journal/entries from internet (Cloudflare) "
                                "(not on the internet allowlist)")
    assert not any("not-the-token" in m for _, m in lines)


def test_no_token_is_named_as_such(caplog):
    caplog.set_level(logging.INFO, logger="middleware")
    middleware, c = _refusal_app()
    with patch("auth.settings", _settings()):
        c.post("/upload/shortcut")
    assert any(r.getMessage().endswith("(no token sent)") for r in caplog.records)


def test_refusal_log_has_an_hourly_budget(caplog):
    caplog.set_level(logging.INFO, logger="middleware")
    middleware, c = _refusal_app()
    with patch.object(middleware, "REFUSAL_LOG_BUDGET", 3):
        for i in range(6):
            c.get(f"/scan/{i}", headers={"host": "api.travelnet.dev"})
        assert len([r for r in caplog.records if r.getMessage().startswith("refused: 403")]) == 3
        middleware._refusal_window["start"] -= 3601
        c.get("/scan/next", headers={"host": "api.travelnet.dev"})
    assert any("3 more refusal(s) not logged" in r.getMessage() for r in caplog.records)


# --- PUBLIC_LOCATION_KEY hex form, and the setup script --------------------------------------------------------------

_spec = importlib.util.spec_from_file_location(
    "token_setup", Path(__file__).resolve().parents[1] / "scripts" / "token_setup.py")
token_setup = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(token_setup)


def test_hex_key_gives_the_same_offsets_as_the_derived_key():
    from public import location
    with patch.object(location, "settings", SimpleNamespace(public_location_key=None, upload_token="tok")):
        derived = location._key()
    pinned = "hex:" + token_setup.derived_location_key("tok").hex()
    with patch.object(location, "settings", SimpleNamespace(public_location_key=pinned, upload_token="other")):
        assert location._key() == derived


def test_a_plain_key_still_works():
    from public import location
    with patch.object(location, "settings", SimpleNamespace(public_location_key="plain", upload_token="tok")):
        assert location._key() == b"plain"


@pytest.fixture
def env(tmp_path):
    p = tmp_path / ".env"
    p.write_text('# comment\nUPLOAD_TOKEN="tok"\nOTHER=1')
    p.chmod(0o600)
    return p


def test_pin_writes_the_derived_key_and_keeps_the_mode(env, capsys):
    token_setup.main(["--env", str(env), "pin-public-location-key"])
    lines = env.read_text().splitlines()
    assert lines[:3] == ["# comment", 'UPLOAD_TOKEN="tok"', "OTHER=1"]
    assert lines[3] == "PUBLIC_LOCATION_KEY=hex:" + token_setup.derived_location_key("tok").hex()
    assert stat.S_IMODE(env.stat().st_mode) == 0o600
    out = capsys.readouterr().out
    assert token_setup.derived_location_key("tok").hex() not in out and "tok" not in out.replace("token", "")
    with pytest.raises(SystemExit):
        token_setup.main(["--env", str(env), "pin-public-location-key"])


def test_add_appends_new_tokens_and_prints_only_names(env, capsys):
    token_setup.main(["--env", str(env), "add", "PHONE_TOKEN", "HEALTH_TOKEN"])
    lines = env.read_text().splitlines()
    phone = token_setup._value(lines, "PHONE_TOKEN")
    health = token_setup._value(lines, "HEALTH_TOKEN")
    assert phone and health and phone != health and len(phone) >= 40
    out = capsys.readouterr().out
    assert phone not in out and health not in out
    assert out.splitlines() == ["PHONE_TOKEN added", "HEALTH_TOKEN added"]
    with pytest.raises(SystemExit):
        token_setup.main(["--env", str(env), "add", "PHONE_TOKEN"])


def test_rotate_replaces_in_place_and_needs_the_pin_for_the_upload_token(env):
    with pytest.raises(SystemExit):
        token_setup.main(["--env", str(env), "rotate", "UPLOAD_TOKEN"])
    assert token_setup._value(env.read_text().splitlines(), "UPLOAD_TOKEN") == "tok"
    token_setup.main(["--env", str(env), "pin-public-location-key"])
    token_setup.main(["--env", str(env), "rotate", "UPLOAD_TOKEN"])
    lines = env.read_text().splitlines()
    assert lines[1].startswith("UPLOAD_TOKEN=") and token_setup._value(lines, "UPLOAD_TOKEN") != "tok"
    assert len(lines) == 4  # replaced, not appended
    with pytest.raises(SystemExit):
        token_setup.main(["--env", str(env), "rotate", "MISSING_TOKEN"])


def test_rejects_names_that_are_not_variables(env):
    with pytest.raises(SystemExit):
        token_setup.main(["--env", str(env), "add", "bad-name"])


@pytest.mark.parametrize("raw,expected", [
    ('"tok" # the owner token', "tok"),
    ("'tok'", "tok"),
    ("tok # comment", "tok"),
    ("tok#not-a-comment", "tok#not-a-comment"),
    ('"has # inside"', "has # inside"),
    ("  tok  ", "tok"),
])
def test_values_are_read_as_compose_reads_them(raw, expected):
    """2026-12-13: a quoted UPLOAD_TOKEN followed by a comment was read with its quotes and comment, so the first pin
    wrote the wrong key and the public offsets moved for three minutes until it was re-pinned from the running API."""
    assert token_setup._value([f"UPLOAD_TOKEN={raw}\n"], "UPLOAD_TOKEN") == expected


def test_pin_uses_the_value_compose_reads(tmp_path):
    p = tmp_path / ".env"
    p.write_text('UPLOAD_TOKEN="tok" # owner\n')
    token_setup.main(["--env", str(p), "pin-public-location-key"])
    assert token_setup._value(p.read_text().splitlines(), "PUBLIC_LOCATION_KEY") == \
        "hex:" + token_setup.derived_location_key("tok").hex()
