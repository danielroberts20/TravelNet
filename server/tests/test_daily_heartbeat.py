from unittest import mock

from scheduled_tasks import daily_heartbeat as hb


def row(key, label, state, last="2026-12-18T02:10:00Z"):
    return {"key": key, "label": label, "state": state, "last_seen": last}


def test_ok_is_calm_and_names_the_bank_sync():
    t, b, urgent = hb.heartbeat_message({"state": "ok", "sources": [row("bank_api", "Bank APIs", "ok"), row("fx", "FX rates", "ok")]})
    assert (t, b, urgent) == ("System OK", "All sources OK, last bank sync 02:10.", False)


def test_ok_without_a_bank_sync_has_no_sync_clause():
    _, b, _ = hb.heartbeat_message({"state": "ok", "sources": [row("bank_api", "Bank APIs", "unknown", None)]})
    assert b == "All sources OK."


def test_amber_names_what_is_late_and_is_not_urgent():
    t, b, urgent = hb.heartbeat_message({"state": "amber", "sources": [row("health", "Health Auto Export", "amber"), row("fx", "FX rates", "ok")]})
    assert "Health Auto Export" in b and "FX" not in b and not urgent


def test_red_is_urgent_and_lists_amber_too():
    _, b, urgent = hb.heartbeat_message({"state": "red", "sources": [row("overland", "Overland location", "red"), row("health", "Health Auto Export", "amber")]})
    assert urgent and "Not reporting: Overland location." in b and "Late: Health Auto Export." in b


def test_flow_sends_one_push():
    status = {"state": "ok", "sources": [row("bank_api", "Bank APIs", "ok")]}
    with mock.patch.object(hb, "build_status", return_value=status), mock.patch.object(hb, "send_notification") as send:
        assert hb.daily_heartbeat_flow.fn() == {"state": "ok"}
    send.assert_called_once()
    assert send.call_args.kwargs["time_sensitive"] is False


def test_registered_and_scheduled():
    from pathlib import Path
    from config.schedules import SCHEDULE_CONFIGS
    src = (Path(__file__).parent.parent / "app" / "deployments.py").read_text()
    assert "from scheduled_tasks.daily_heartbeat import daily_heartbeat_flow" in src
    assert '"daily-heartbeat":' in src and "daily_heartbeat_flow," in src
    assert SCHEDULE_CONFIGS["daily-heartbeat"][0] == "0 8 * * *"


def test_record_sent_writes_the_time_and_never_raises(tmp_path):
    import json
    f = tmp_path / "hb.json"
    hb.record_sent(f)
    assert json.loads(f.read_text())["sent_at"].endswith("Z")
    hb.record_sent(tmp_path / "missing_dir" / "hb.json")      # unwritable: logged, not raised


def test_status_exposes_the_last_sent_time(monkeypatch):
    import metadata.system_status as ss
    monkeypatch.setattr(ss, "_heartbeat_sent_at", lambda: "2026-12-18T08:00:03Z")
    from contextlib import contextmanager

    @contextmanager
    def fake_conn(read_only=True):
        yield None

    monkeypatch.setattr(ss, "get_conn", fake_conn)
    monkeypatch.setattr(ss, "capture_policy_for", lambda *a, **k: type("P", (), {"mode": "full"})())
    assert ss.build_status(sources=())["daily_heartbeat"] == {"last_sent_at": "2026-12-18T08:00:03Z"}
