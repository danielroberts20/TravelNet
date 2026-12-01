"""TN-017: every flow reports crashes, and a daily check finds flows that have stopped succeeding."""
import ast
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

import notifications
from scheduled_tasks import check_flow_freshness as cff

APP = Path(__file__).resolve().parents[1] / "app"
NOW = datetime(2026, 12, 2, 9, 30, tzinfo=timezone.utc)


# --- every flow has the crash hook ---

def _flow_decorators():
    for p in APP.rglob("*.py"):
        if "tests" in p.relative_to(APP).parts:
            continue
        tree = ast.parse(p.read_text())
        for n in ast.walk(tree):
            if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)):
                for d in n.decorator_list:
                    if isinstance(d, ast.Call) and getattr(d.func, "id", getattr(d.func, "attr", "")) == "flow":
                        yield str(p.relative_to(APP)), n.name, {k.arg for k in d.keywords}


def test_every_flow_reports_failures_and_crashes():
    flows = list(_flow_decorators())
    assert len(flows) >= 40
    missing = [(f, n) for f, n, kw in flows if not {"on_failure", "on_crashed"} <= kw]
    assert missing == []


# --- the hook itself ---

def _state(*, failed=False, crashed=False, completed=False, message=None):
    s = MagicMock()
    s.is_failed.return_value, s.is_crashed.return_value, s.is_completed.return_value = failed, crashed, completed
    s.message = message
    return s


def _fire(state):
    flow = MagicMock()
    flow.name = "Backup DB"
    with patch("notifications.send_notification") as send, patch.object(notifications.requests, "post") as post:
        notifications.notify_on_completion(flow, MagicMock(), state)
    return send.call_args.kwargs, post.call_args.kwargs["json"]["message"]


def test_a_crash_is_a_time_sensitive_alert_saying_crashed():
    push, log_line = _fire(_state(crashed=True))
    assert push["time_sensitive"] is True and "Crashed" in push["body"]
    assert "crashed" in log_line


def test_a_failure_is_still_time_sensitive():
    push, log_line = _fire(_state(failed=True, message="boom"))
    assert push["time_sensitive"] is True and push["body"] == "boom" and "failed" in log_line


# --- how often a schedule should run ---

@pytest.mark.parametrize("cron,tz,expected", [
    ("*/5 * * * *", None, timedelta(minutes=5)),
    ("0 1 * * *", "Australia/Melbourne", timedelta(days=1)),
    ("0 4 5 * *", "UTC", timedelta(days=31)),
])
def test_expected_period(cron, tz, expected):
    got = cff.expected_period(cron, tz, NOW)
    assert expected - timedelta(hours=1) <= got <= expected + timedelta(days=0 if expected < timedelta(days=2) else 1, hours=1)


def test_uneven_schedule_uses_its_longest_gap():
    got = cff.expected_period("0 3 2,9,16,23 * *", "UTC", NOW)       # gaps of 7 days and a longer one at month end
    assert got >= timedelta(days=7)


# --- who is stale ---

def dep(i, name, cron="0 1 * * *", paused=False, created="2026-01-01T00:00:00Z", active=True):
    return {"id": i, "name": name, "paused": paused, "created": created,
            "schedules": [{"active": active, "schedule": {"cron": cron, "timezone": "UTC"}}] if cron else []}


def test_recent_success_is_fine_and_old_success_is_stale():
    deps = [dep("a", "Daily ok"), dep("b", "Daily stale")]
    last = {"a": NOW - timedelta(hours=20), "b": NOW - timedelta(days=4)}
    stale = cff.find_stale(deps, last, NOW)
    assert [s["name"] for s in stale] == ["Daily stale"]


def test_limit_is_three_gaps_with_a_two_hour_floor():
    frequent = dep("f", "Every 5 min", cron="*/5 * * * *")
    assert cff.find_stale([frequent], {"f": NOW - timedelta(hours=1, minutes=50)}, NOW) == []
    assert cff.find_stale([frequent], {"f": NOW - timedelta(hours=3)}, NOW) != []
    daily = dep("d", "Daily")
    assert cff.find_stale([daily], {"d": NOW - timedelta(hours=71)}, NOW) == []
    assert cff.find_stale([daily], {"d": NOW - timedelta(hours=73)}, NOW) != []


def test_manual_paused_and_inactive_deployments_are_skipped():
    deps = [dep("m", "Manual", cron=None), dep("p", "Paused", paused=True), dep("i", "Inactive", active=False)]
    assert cff.find_stale(deps, {}, NOW) == []


def test_no_success_on_record_is_flagged_only_when_the_visible_history_covers_the_limit():
    old = dep("old", "Old daily", created="2026-01-01T00:00:00Z")
    new = dep("new", "New daily", created="2026-12-02T08:00:00Z")
    long_history = NOW - timedelta(days=30)
    stale = cff.find_stale([old, new], {}, NOW, history_start=long_history)
    assert [s["name"] for s in stale] == ["Old daily"] and stale[0]["age"] is None


def test_short_prefect_history_cannot_condemn_a_monthly_flow():
    monthly = dep("m", "Monthly", cron="0 8 2 * *", created="2026-05-31T00:00:00Z")
    two_weeks = NOW - timedelta(days=14)
    assert cff.find_stale([monthly], {}, NOW, history_start=two_weeks) == []      # limit is ~93 days; we only see 14
    assert cff.find_stale([monthly], {}, NOW, history_start=NOW - timedelta(days=120)) != []


def test_a_bad_cron_does_not_hide_other_deployments():
    deps = [dep("x", "Broken", cron="not a cron"), dep("b", "Daily stale")]
    stale = cff.find_stale(deps, {"b": NOW - timedelta(days=9)}, NOW)
    assert [s["name"] for s in stale] == ["Daily stale"]


def test_alert_text_lists_names_and_ages():
    text = cff.format_alert([{"name": "Backup DB", "age": timedelta(days=4), "period": timedelta(days=1)},
                             {"name": "Never", "age": None, "period": timedelta(days=1)}])
    assert "2 flow(s)" in text and "Backup DB: last success 4d ago" in text and "Never: never succeeded" in text


def test_alert_is_truncated_to_ten_lines():
    many = [{"name": f"f{i}", "age": timedelta(days=9), "period": timedelta(days=1)} for i in range(14)]
    assert "…and 4 more" in cff.format_alert(many)


# --- the flow ---

def _run(deployments, last_success, *, fetch_error=None):
    with patch.object(cff, "get_run_logger"), patch.object(cff, "error_notification") as notify, \
         patch.object(cff, "fetch_deployments", side_effect=fetch_error, return_value=deployments), \
         patch.object(cff, "fetch_last_success", side_effect=lambda i: last_success.get(i)), \
         patch.object(cff, "fetch_history_start", return_value=None):
        result = cff.check_flow_freshness_flow.fn()
    return result, notify


def test_flow_notifies_once_for_all_stale_flows():
    now = datetime.now(timezone.utc)
    result, notify = _run([dep("a", "A"), dep("b", "B"), dep("c", "C")],
                          {"a": now - timedelta(days=9), "b": now - timedelta(days=9), "c": now})
    assert notify.call_count == 1 and result["stale"] == ["A", "B"]


def test_flow_is_silent_when_everything_is_fresh():
    now = datetime.now(timezone.utc)
    result, notify = _run([dep("a", "A")], {"a": now - timedelta(hours=3)})
    notify.assert_not_called()
    assert result == {"scheduled": 1, "stale": []}


def test_unreachable_prefect_fails_the_flow_loudly():
    with pytest.raises(RuntimeError):
        _run([], {}, fetch_error=RuntimeError("prefect unreachable"))


def test_flow_is_scheduled_daily_and_registered():
    from config.schedules import SCHEDULE_CONFIGS
    assert SCHEDULE_CONFIGS["check-flow-freshness"][0] == "30 9 * * *"
