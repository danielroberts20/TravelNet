"""The PC drops off the network for a while: no false "offline", one retry, and the failure still reaches MLflow."""

import logging
from datetime import datetime, timedelta, timezone

import paramiko
import pytest

from compute.ssh import Debounce
from scheduled_tasks import describe_photos as dp

LOG = logging.getLogger("test")
T0 = datetime(2027, 1, 3, 10, 0, tzinfo=timezone.utc)


def _at(seconds):
    return T0 + timedelta(seconds=seconds)


def test_a_short_drop_is_not_offline_and_a_long_one_is():
    d = Debounce(60)
    assert d.update(True, _at(0)) is True
    assert d.update(False, _at(10)) is True
    assert d.update(False, _at(40)) is True
    assert d.update(True, _at(50)) is True
    assert d.update(False, _at(60)) is True               # the count starts again after a success
    assert d.update(False, _at(119)) is True
    assert d.update(False, _at(120)) is False
    assert d.update(True, _at(130)) is True               # back at once


def test_a_pc_that_was_never_reachable_reads_false_at_once():
    assert Debounce(60).update(False, _at(0)) is False


def test_describe_is_retried_once_after_a_lost_connection(monkeypatch):
    calls = []

    def fake(conn, redescribe, limit, log):
        calls.append(1)
        if len(calls) == 1:
            raise paramiko.SSHException("Timeout opening channel.")
        return {"ok": 1}, [7]

    monkeypatch.setattr(dp, "describe", fake)
    monkeypatch.setattr(dp.time, "sleep", lambda s: None)
    assert dp.describe_with_retry(None, False, 10, LOG) == ({"ok": 1}, [7]) and len(calls) == 2


@pytest.mark.parametrize("error, tries", [(TimeoutError(), 2), (dp.PcError("the GPU is not used"), 1)])
def test_only_connection_errors_are_retried_and_only_once(monkeypatch, error, tries):
    calls = []

    def fake(*args):
        calls.append(1)
        raise error

    monkeypatch.setattr(dp, "describe", fake)
    monkeypatch.setattr(dp.time, "sleep", lambda s: None)
    with pytest.raises(type(error)):
        dp.describe_with_retry(None, False, 10, LOG)
    assert len(calls) == tries


def test_a_failure_while_connecting_is_recorded_over_a_new_connection(monkeypatch):
    seen = {}

    class Dead:
        def __enter__(self):
            raise paramiko.SSHException("Timeout opening channel.")

        def __exit__(self, *exc):
            pass

    class Fresh:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            pass

    monkeypatch.setattr(dp, "OllamaOverSSH", Dead)
    monkeypatch.setattr(dp, "PcShell", Fresh)
    monkeypatch.setattr(dp.store, "start_run", lambda *a: 5)
    monkeypatch.setattr(dp.store, "finish_run", lambda conn, run_id, status, result: seen.update(status=status))
    monkeypatch.setattr(dp.store, "set_mlflow_run", lambda conn, run_id, mlflow_id: seen.update(mlflow=mlflow_id))
    monkeypatch.setattr(dp.pc_runs, "record", lambda shell, *a, **k: "abc123")
    with pytest.raises(paramiko.SSHException):
        dp.describe(None, False, 10, LOG)
    assert seen == {"status": "failed", "mlflow": "abc123"}
