import sqlite3
from datetime import datetime, timezone
from unittest import mock

from scheduled_tasks import triage_failures as tr
from scheduled_tasks import trevor_client as tc

NOW = datetime(2026, 12, 19, 7, 30, tzinfo=timezone.utc)


def test_scrub_removes_credentials_and_caps_length():
    t = tc.scrub("401 for https://x/api?token=abc123 and Authorization: Bearer zzz plus " + "A" * 40 + " end")
    assert "abc123" not in t and "zzz" not in t and "A" * 40 not in t and "[redacted]" in t
    assert len(tc.scrub("word " * 1000)) == 600


def test_triage_builds_scrubbed_facts():
    run = {"id": "r1", "flow_id": "f1", "start_time": "t", "state": {"name": "Failed", "message": "boom token=SECRET1"}}
    f = tr.build_facts(run, "check-fx", [{"state": {"name": "Completed"}, "start_time": "a"}])
    assert f["flow"] == "check-fx" and "SECRET1" not in f["error"] and f["recent_runs"][0]["state"] == "Completed"


def test_triage_skips_itself_caps_new_notes_and_is_free_when_off():
    runs = [{"id": f"r{i}", "flow_id": f"f{i}", "start_time": "t", "state": {"name": "Failed", "message": "e"}} for i in range(6)]

    def fake_post(path, body):
        if path == "/flows/filter":
            fid = body["flows"]["id"]["any_"][0]
            return [{"name": tr.SELF if fid == "f0" else f"flow-{fid}"}]
        return []

    sent = []
    with mock.patch.object(tr, "feature_on", return_value=True), mock.patch.object(tr, "failed_runs", return_value=runs), \
         mock.patch.object(tr, "_post", fake_post):
        out = tr.run_triage(now=NOW, post=lambda f, s, facts: sent.append(s) or {"status": "ok"})
    assert "run:r0" not in sent and len(sent) == tr.MAX_PER_RUN and out["new_notes"] == 3
    with mock.patch.object(tr, "feature_on", return_value=False), mock.patch.object(tr, "failed_runs") as fr:
        assert tr.run_triage()["status"] == "skipped"
    fr.assert_not_called()


def test_registered_and_scheduled():
    from pathlib import Path
    from config.schedules import SCHEDULE_CONFIGS
    src = (Path(__file__).parent.parent / "app" / "deployments.py").read_text()
    for imp in ("from scheduled_tasks.detect_spend_anomalies import detect_spend_anomalies_flow",
                "from scheduled_tasks.triage_failures import triage_failures_flow"):
        assert imp in src
    assert SCHEDULE_CONFIGS["detect-spend-anomalies"][0] == "25 8 * * *" and SCHEDULE_CONFIGS["triage-failures"][0] == "*/30 * * * *"


def test_recent_runs_filter_matches_prefects_schema():
    """Regression: a live 422 showed flow_id is not allowed under flow_runs; the flow filter is top-level."""
    b = tr.recent_runs_body("f1")
    assert b["flows"] == {"id": {"any_": ["f1"]}} and "flow_id" not in b["flow_runs"]
