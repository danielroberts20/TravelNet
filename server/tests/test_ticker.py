"""The in-worker ticker: when jobs are due, how failures are reported, and the freshness rule for its state."""
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock

import pytest

import ticker
from config.schedules import SCHEDULE_CONFIGS, TICKER_SCHEDULES
from scheduled_tasks import check_flow_freshness as cff

T0 = datetime(2026, 12, 18, 4, 5, 0, tzinfo=timezone.utc)   # :05, a 5-minute slot, not a compute-power slot


def test_is_due_every_five_minutes_and_compute_power_slots():
    assert ticker.is_due("*/5 * * * *", T0)
    assert not ticker.is_due("*/5 * * * *", T0 + timedelta(minutes=1))
    cp = TICKER_SCHEDULES["check-compute-power"][0]
    assert ticker.is_due(cp, T0.replace(minute=22))
    assert not ticker.is_due(cp, T0)


def test_tick_runs_each_due_job_once_per_slot(monkeypatch):
    calls = []
    jobs = {"check-watchdog": lambda: calls.append("w"), "poll-shelly": lambda: calls.append("p"),
            "check-compute-power": lambda: calls.append("c")}
    state, last = {}, {}
    monkeypatch.setattr(ticker, "write_state", lambda *a, **k: None)
    ticker.tick(state, jobs, last, T0 + timedelta(seconds=3))
    ticker.tick(state, jobs, last, T0 + timedelta(seconds=13))      # same minute: nothing more
    assert sorted(calls) == ["p", "w"]
    ticker.tick(state, jobs, last, T0.replace(minute=7))
    assert calls.count("c") == 1


def test_a_failing_job_does_not_stop_the_others(monkeypatch):
    monkeypatch.setattr(ticker, "write_state", lambda *a, **k: None)
    monkeypatch.setattr(ticker, "_push", lambda *a, **k: None)
    monkeypatch.setattr(ticker, "_log_to_api", lambda *a, **k: None)
    ran = []

    def boom():
        raise RuntimeError("shelly down")

    jobs = {"check-watchdog": boom, "poll-shelly": lambda: ran.append("p"), "check-compute-power": lambda: None}
    state = {}
    ticker.tick(state, jobs, {}, T0)
    assert ran == ["p"]
    assert "shelly down" in state["check-watchdog"]["last_error"]
    assert "last_success" in state["poll-shelly"]


def test_failure_pushes_once_then_reminds_then_recovers():
    push, log = MagicMock(), MagicMock()
    state = {}
    err = RuntimeError("x")
    ticker.record_result(state, "job", T0, err, push=push, log_to_api=log)
    ticker.record_result(state, "job", T0 + timedelta(minutes=5), err, push=push, log_to_api=log)
    assert push.call_count == 1 and push.call_args[0][2] is True          # time sensitive
    ticker.record_result(state, "job", T0 + timedelta(hours=6, minutes=1), err, push=push, log_to_api=log)
    assert push.call_count == 2                                            # reminder
    ticker.record_result(state, "job", T0 + timedelta(hours=7), None, push=push, log_to_api=log)
    assert push.call_count == 3 and "Recovered" in push.call_args[0][1]
    assert "failing_since" not in state["job"]


def test_success_after_unnotified_failure_is_quiet():
    push = MagicMock()
    state = {"job": {"failing_since": T0.isoformat()}}
    ticker.record_result(state, "job", T0, None, push=push, log_to_api=MagicMock())
    push.assert_not_called()


def test_state_round_trip(tmp_path):
    p = tmp_path / "s.json"
    ticker.write_state({"a": {"last_success": "x"}}, p)
    assert ticker.read_state(p) == {"a": {"last_success": "x"}}
    assert ticker.read_state(tmp_path / "missing.json") == {}


def test_ticker_schedules_have_manual_deployments_and_no_prefect_schedule():
    for name in TICKER_SCHEDULES:
        assert name in SCHEDULE_CONFIGS and SCHEDULE_CONFIGS[name][0] is None


# --- freshness rule ---

def test_freshness_flags_ticker_jobs_but_not_a_fresh_install():
    now = T0
    assert cff.find_stale_ticker({}, TICKER_SCHEDULES, now) == []
    fresh = {n: {"last_success": (now - timedelta(minutes=10)).isoformat()} for n in TICKER_SCHEDULES}
    assert cff.find_stale_ticker(fresh, TICKER_SCHEDULES, now) == []
    fresh["poll-shelly"]["last_success"] = (now - timedelta(hours=3)).isoformat()
    del fresh["check-watchdog"]
    names = [s["name"] for s in cff.find_stale_ticker(fresh, TICKER_SCHEDULES, now)]
    assert names == ["check-watchdog", "poll-shelly"]
