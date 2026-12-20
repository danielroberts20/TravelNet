import sqlite3
from datetime import datetime, timezone
from unittest import mock

from scheduled_tasks import anomaly_explainer as an
from scheduled_tasks import triage_failures as tr
from scheduled_tasks import trevor_client as tc

NOW = datetime(2026, 12, 19, 7, 30, tzinfo=timezone.utc)


def test_scrub_removes_credentials_and_caps_length():
    t = tc.scrub("401 for https://x/api?token=abc123 and Authorization: Bearer zzz plus " + "A" * 40 + " end")
    assert "abc123" not in t and "zzz" not in t and "A" * 40 not in t and "[redacted]" in t
    assert len(tc.scrub("word " * 1000)) == 600


def anomaly_db(tmp_path):
    c = sqlite3.connect(tmp_path / "t.db"); c.row_factory = sqlite3.Row
    c.executescript("""
      CREATE TABLE ml_anomalies (id INTEGER PRIMARY KEY, detected_at TEXT, domain TEXT, anomaly_type TEXT, severity REAL,
                                 context_json TEXT, explained INTEGER DEFAULT 0, place_id INTEGER, created_at TEXT);
      CREATE TABLE daily_summary (date TEXT, steps INTEGER, spend_gbp REAL, city TEXT);
      INSERT INTO daily_summary VALUES ('2026-12-15', 9000, 20.0, 'Melbourne'), ('2026-12-16', 9100, 190.0, 'Melbourne');
      INSERT INTO ml_anomalies VALUES (1, '2026-12-16T10:00:00Z', 'finance', 'spend', 0.9, '{"z": 4.2}', 0, NULL, 'x');
      INSERT INTO ml_anomalies VALUES (2, '2026-12-10T10:00:00Z', 'finance', 'spend', 0.5, '{}', 1, NULL, 'x');
      INSERT INTO ml_anomalies VALUES (3, '2026-10-01T10:00:00Z', 'finance', 'spend', 0.5, '{}', 0, NULL, 'x');
    """)
    return c


class Ctx:
    def __init__(self, c): self.c = c
    def __enter__(self): return self.c
    def __exit__(self, *a): return False


def test_anomaly_facts_include_nearby_days(tmp_path):
    c = anomaly_db(tmp_path)
    f = an.build_facts(c, c.execute("SELECT * FROM ml_anomalies WHERE id=1").fetchone())
    assert f["anomaly"]["type"] == "spend" and '"z": 4.2' in f["anomaly"]["context"]
    assert [d["spend_gbp"] for d in f["nearby_days"]] == [20.0, 190.0]


def test_only_recent_unexplained_anomalies_are_sent(tmp_path):
    c = anomaly_db(tmp_path); sent = []
    with mock.patch.object(an, "feature_on", return_value=True), mock.patch.object(an, "get_conn", return_value=Ctx(c)):
        out = an.run_anomaly_explainer(now=NOW, post=lambda f, s, facts: sent.append((f, s)) or {"status": "ok"})
    assert sent == [("anomaly", "ml_anomaly:1")] and out["explained"] == 1


def test_anomaly_flow_is_free_when_off():
    with mock.patch.object(an, "feature_on", return_value=False), mock.patch.object(an, "get_conn") as g:
        assert an.run_anomaly_explainer()["status"] == "skipped"
    g.assert_not_called()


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
    for imp in ("from scheduled_tasks.anomaly_explainer import anomaly_explainer_flow",
                "from scheduled_tasks.triage_failures import triage_failures_flow"):
        assert imp in src
    assert SCHEDULE_CONFIGS["anomaly-explainer"][0] == "25 8 * * *" and SCHEDULE_CONFIGS["triage-failures"][0] == "*/30 * * * *"


def test_recent_runs_filter_matches_prefects_schema():
    """Regression: a live 422 showed flow_id is not allowed under flow_runs; the flow filter is top-level."""
    b = tr.recent_runs_body("f1")
    assert b["flows"] == {"id": {"any_": ["f1"]}} and "flow_id" not in b["flow_runs"]
