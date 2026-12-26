"""OpenAI credit estimate: paging, maths, cache, error handling (key never leaks), flow, route."""
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

import openai_budget as ob
from config.settings import settings

NOW = datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc)
KEY = "sk-admin-SECRET-VALUE"


def bucket(*values, currency="usd"):
    return {"object": "bucket", "results": [{"amount": {"value": v, "currency": currency}} for v in values]}


def page(buckets, next_page=None):
    return {"data": buckets, "has_more": bool(next_page), "next_page": next_page}


def fake_get(*pages):
    """A requests.get stand-in returning the given JSON bodies in order; records every call."""
    calls, queue = [], list(pages)

    def get(url, headers=None, params=None, timeout=None):
        calls.append({"url": url, "headers": headers, "params": dict(params or {})})
        body = queue.pop(0)
        resp = MagicMock()
        if isinstance(body, Exception):
            resp.raise_for_status.side_effect = body
        else:
            resp.json.return_value = body
        return resp
    get.calls = calls
    return get


@pytest.fixture(autouse=True)
def configured(monkeypatch):
    ob.reset_cache()
    entries = []
    monkeypatch.setattr(ob.credit_table, "insert", entries.append)
    monkeypatch.setattr(ob.credit_table, "latest", lambda: entries[-1] if entries else None)
    monkeypatch.setattr(ob.credit_table, "recent", lambda limit=5: entries[::-1][:limit])
    monkeypatch.setattr(settings, "openai_admin_key", KEY)
    monkeypatch.setattr(settings, "openai_credit_start", 10.0)
    monkeypatch.setattr(settings, "openai_credit_since", "2026-11-20")
    monkeypatch.setattr(settings, "openai_credit_low", 2.0)
    yield
    ob.reset_cache()


# ---- parse_since ----

def test_parse_since():
    assert ob.parse_since("2026-11-20") == int(datetime(2026, 11, 20, tzinfo=timezone.utc).timestamp())
    assert ob.parse_since(" 2026-11-20 ") is not None
    for bad in (None, "", "20/11/2026", "2026-13-01", "tomorrow"):
        assert ob.parse_since(bad) is None


# ---- fetching ----

def test_sums_every_bucket_and_result():
    get = fake_get(page([bucket(0.5, 0.25), bucket(1.0)]))
    assert ob.fetch_total_spend(KEY, 123, get=get) == pytest.approx(1.75)
    call = get.calls[0]
    assert call["params"] == {"start_time": 123, "bucket_width": "1d", "limit": 180}
    assert call["headers"] == {"Authorization": f"Bearer {KEY}"} and call["url"] == ob.COSTS_URL


def test_follows_the_page_cursor_and_always_sends_a_limit():
    get = fake_get(page([bucket(1.0)], next_page="cur1"), page([bucket(2.0)], next_page="cur2"), page([bucket(0.5)]))
    assert ob.fetch_total_spend(KEY, 1, get=get) == pytest.approx(3.5)
    assert [c["params"].get("page") for c in get.calls] == [None, "cur1", "cur2"]
    assert all(c["params"]["limit"] == 180 for c in get.calls)


def test_stops_after_the_page_cap(monkeypatch):
    monkeypatch.setattr(ob, "MAX_PAGES", 3)
    get = fake_get(*[page([bucket(1.0)], next_page=f"c{i}") for i in range(10)])
    assert ob.fetch_total_spend(KEY, 1, get=get) == pytest.approx(3.0) and len(get.calls) == 3


def test_ignores_non_usd_and_missing_values():
    get = fake_get(page([bucket(1.0), bucket(5.0, currency="eur"), {"results": [{"amount": {}}, {}]}, {}]))
    assert ob.fetch_total_spend(KEY, 1, get=get) == pytest.approx(1.0)


def test_http_errors_raise():
    get = fake_get(RuntimeError("boom"))
    with pytest.raises(RuntimeError):
        ob.fetch_total_spend(KEY, 1, get=get)


# ---- maths ----

def test_build_budget_remaining_and_low_flag():
    b = ob.build_budget(7.5, 10.0, "2026-11-20", 2.0, NOW)
    assert b["remaining"] == 2.5 and b["low"] is False and b["as_of"] == "2026-12-03T10:00:00Z" and b["stale"] is False
    assert ob.build_budget(8.5, 10.0, "2026-11-20", 2.0, NOW)["low"] is True
    over = ob.build_budget(11.0, 10.0, "2026-11-20", 2.0, NOW)
    assert over["remaining"] == -1.0 and over["low"] is True


# ---- get_budget ----

def test_not_configured_cases(monkeypatch):
    for name, value in [("openai_admin_key", None), ("openai_admin_key", ""), ("openai_credit_start", None),
                        ("openai_credit_since", None), ("openai_credit_since", "garbage")]:
        monkeypatch.setattr(settings, "openai_admin_key", KEY)
        monkeypatch.setattr(settings, "openai_credit_start", 10.0)
        monkeypatch.setattr(settings, "openai_credit_since", "2026-11-20")
        monkeypatch.setattr(settings, name, value)
        assert ob.get_budget(get=fake_get()) == {"configured": False}, (name, value)


def test_get_budget_computes_and_caches():
    get = fake_get(page([bucket(3.0)]))
    first = ob.get_budget(now=NOW, get=get)
    assert first["remaining"] == 7.0 and first["configured"] is True
    again = ob.get_budget(now=NOW, get=get)                       # served from the cache: no second call
    assert again == first and len(get.calls) == 1
    get2 = fake_get(page([bucket(4.0)]))
    assert ob.get_budget(force=True, now=NOW, get=get2)["remaining"] == 6.0


def test_cache_expires(monkeypatch):
    get = fake_get(page([bucket(1.0)]), page([bucket(2.0)]))
    ob.get_budget(now=NOW, get=get)
    real = ob.time.time
    monkeypatch.setattr(ob.time, "time", lambda: real() + ob.CACHE_TTL_S + 1)
    assert ob.get_budget(now=NOW, get=get)["remaining"] == 8.0 and len(get.calls) == 2


def test_error_without_cache_returns_a_short_label_never_the_key():
    err = SimpleNamespace(response=SimpleNamespace(status_code=401))
    exc = RuntimeError(f"401 Unauthorized for {KEY}")
    exc.response = err.response
    out = ob.get_budget(now=NOW, get=fake_get(exc))
    assert out == {"configured": True, "error": "HTTP 401"} and KEY not in str(out)


def test_error_with_cache_returns_stale_figures():
    ob.get_budget(now=NOW, get=fake_get(page([bucket(3.0)])))
    out = ob.get_budget(force=True, now=NOW, get=fake_get(ConnectionError(f"cannot reach, key {KEY}")))
    assert out["remaining"] == 7.0 and out["stale"] is True and out["error"] == "ConnectionError" and KEY not in str(out)


# ---- the daily flow ----

from scheduled_tasks import check_openai_budget as flow_mod  # noqa: E402


def run_flow(budget):
    with patch.object(flow_mod, "get_run_logger"), patch.object(flow_mod, "get_budget", return_value=budget), \
         patch.object(flow_mod, "warning_notification") as warn:
        result = flow_mod.check_openai_budget_flow.fn()
    return result, warn


def test_flow_does_nothing_when_not_configured():
    result, warn = run_flow({"configured": False})
    assert result == {"configured": False} and not warn.called


def test_flow_is_quiet_when_credit_is_fine():
    result, warn = run_flow(ob.build_budget(5.0, 10.0, "2026-11-20", 2.0, NOW))
    assert result["low"] is False and not warn.called


def test_flow_pushes_one_warning_when_low():
    result, warn = run_flow(ob.build_budget(8.4, 10.0, "2026-11-20", 2.0, NOW))
    assert result["low"] is True and warn.call_count == 1
    msg = warn.call_args[0][0]
    assert "$1.60" in msg and "$10.00" in msg and "2026-11-20" in msg and "estimate" in msg


def test_flow_message_when_used_up():
    assert "is used up" in flow_mod.low_credit_message(ob.build_budget(11.0, 10.0, "2026-11-20", 2.0, NOW))


def test_flow_raises_on_openai_errors_so_the_failure_hook_fires():
    with pytest.raises(RuntimeError, match="HTTP 500"):
        run_flow({"configured": True, "error": "HTTP 500"})
    stale = {**ob.build_budget(1.0, 10.0, "2026-11-20", 2.0, NOW), "stale": True, "error": "HTTP 429"}
    with pytest.raises(RuntimeError, match="HTTP 429"):
        run_flow(stale)


def test_flow_is_registered_and_scheduled():
    """Read the registry from source: importing `deployments` pulls in the whole app, which this test does not need."""
    from pathlib import Path
    from config.schedules import SCHEDULE_CONFIGS
    src = (Path(__file__).resolve().parents[1] / "app" / "deployments.py").read_text()
    assert "from scheduled_tasks.check_openai_budget import check_openai_budget_flow" in src
    assert '"check-openai-budget":' in src and "check_openai_budget_flow," in src
    assert SCHEDULE_CONFIGS["check-openai-budget"][0] == "10 10 * * *"


# ---- the route ----

def test_route_is_private_and_token_protected():
    from metadata import router as r
    route = next(x for x in r.router.routes if getattr(x, "path", "") == "/openai-budget")
    assert route.dependencies, "route must require the upload token"
    with patch("openai_budget.get_budget", return_value={"configured": False}):
        assert r.get_openai_budget() == {"configured": False}
    import middleware
    assert not middleware._api_path_allowed("/metadata/openai-budget")


# ---- the settings must never stop the API from starting (a blank template line once broke CI) ----

def test_blank_or_garbage_optional_numbers_turn_the_feature_off_not_the_app_off():
    from config.settings import Settings, lenient_float
    assert lenient_float("") is None and lenient_float("   ") is None and lenient_float(None) is None
    assert lenient_float("abc") is None and lenient_float("9.956") == 9.956 and lenient_float(10) == 10.0
    assert lenient_float("", 2.0) == 2.0 and lenient_float("nope", 2.0) == 2.0
    v = Settings._credit_start_lenient.__func__
    assert v(Settings, "") is None and v(Settings, "x") is None and v(Settings, "9.5") == 9.5
    low = Settings._credit_low_lenient.__func__
    assert low(Settings, "") == 2.0 and low(Settings, "junk") == 2.0 and low(Settings, "3") == 3.0


def test_env_example_has_no_blank_values_for_the_optional_openai_settings():
    from pathlib import Path
    text = (Path(__file__).resolve().parents[1] / ".env.example").read_text()
    for line in text.splitlines():
        if line.startswith("OPENAI_ADMIN_KEY") or line.startswith("OPENAI_CREDIT"):
            assert line.split("=", 1)[1].strip() != "", f"blank value would be parsed from the template: {line}"


# ---- balances entered by hand ----

def test_set_balance_does_not_subtract_todays_earlier_spend_twice():
    out = ob.save_balance("set", 20.0, now=NOW, get=fake_get(page([bucket(1.5)]), page([bucket(1.5)])))
    assert out["remaining"] == 20.0 and out["spent"] == 0.0 and out["since"] == "2026-12-03"
    later = ob.get_budget(force=True, now=NOW, get=fake_get(page([bucket(2.0)])))
    assert later["remaining"] == 19.5 and later["history"][0]["kind"] == "set"


def test_topup_adds_to_the_balance_in_force():
    out = ob.save_balance("topup", 5.0, now=NOW, get=fake_get(page([bucket(4.0)])))
    assert out["starting"] == 15.0 and out["remaining"] == 11.0 and out["since"] == "2026-11-20"


def test_nothing_is_saved_when_openai_does_not_answer():
    def boom(*a, **k):
        raise TimeoutError(KEY)
    with pytest.raises(ob.BudgetError) as e:
        ob.save_balance("set", 20.0, now=NOW, get=boom)
    assert KEY not in str(e.value) and ob.credit_table.latest() is None


def test_post_route_validates():
    from fastapi import HTTPException
    from pydantic import ValidationError
    from metadata import router as r
    for bad in ({"mode": "set", "amount": -1}, {"mode": "other", "amount": 1}, {"mode": "set", "amount": "inf"}):
        with pytest.raises(ValidationError):
            r.CreditUpdate(**bad)
    with pytest.raises(HTTPException):
        r.post_openai_budget(r.CreditUpdate(mode="topup", amount=0))


def test_table_keeps_history_newest_first(tmp_path, monkeypatch):
    import sqlite3
    from contextlib import contextmanager
    from database.openai_credit import table as t

    @contextmanager
    def conn_(read_only=False):
        c = sqlite3.connect(tmp_path / "t.db")
        with c:
            yield c
        c.close()
    monkeypatch.setattr(t, "get_conn", conn_)
    real = t.OpenAiCreditTable()
    real.init()
    for n in (1.0, 2.0):
        real.insert(t.CreditRecord("2026-12-03T10:00:00Z", "set", n, n, "2026-12-03", 0.0))
    assert [e.balance for e in real.recent()] == [2.0, 1.0]
