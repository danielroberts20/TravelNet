"""The compute PC's logs: what the follower sends, and what the Pi keeps."""

import io
import json
from datetime import datetime, timedelta, timezone

import pytest

from compute import logs, pc_follow

T0 = datetime(2027, 1, 3, 10, 0, tzinfo=timezone.utc)


def _sent(out: io.StringIO) -> list[dict]:
    messages = [json.loads(row) for row in out.getvalue().splitlines()]
    out.seek(0)
    out.truncate()
    return messages


@pytest.fixture
def pc(tmp_path, monkeypatch):
    jobs = tmp_path / "jobs"
    jobs.mkdir()
    guard = tmp_path / "power-guard.log"
    monkeypatch.setattr(pc_follow, "JOBS", str(jobs))
    monkeypatch.setattr(pc_follow, "GUARD_LOG", str(guard))
    monkeypatch.setattr(pc_follow, "DOCKER", str(tmp_path / "no-docker"))
    return jobs, guard


def test_a_job_log_is_followed_until_its_folder_goes(pc):
    jobs, _ = pc
    job = jobs / "tn-ml-abc"
    job.mkdir()
    (job / "log").write_text("one\ntw")
    out = io.StringIO()
    follower = pc_follow.Follower({}, out)
    follower.scan_jobs()
    assert [m["l"] for m in _sent(out)] == ["job tn-ml-abc started", "one"]
    with open(job / "log", "a") as f:
        f.write("o\nlast")
    (job / "log").unlink()
    job.rmdir()
    follower.scan_jobs()
    messages = _sent(out)
    assert [m["l"] for m in messages if "l" in m] == ["two", "last", "job tn-ml-abc finished"]
    assert {"drop": "job:tn-ml-abc"} in messages


def test_a_new_connection_carries_on_from_the_cursors(pc):
    jobs, guard = pc
    job = jobs / "tn-ml-abc"
    job.mkdir()
    (job / "log").write_text("one\ntwo\n")
    guard.write_text("g1\ng2\n", encoding="utf-8-sig")
    out = io.StringIO()
    follower = pc_follow.Follower({"job:tn-ml-abc": 4, "guard": "g1"}, out)
    follower.scan_jobs()
    follower.scan_guard()
    assert [(m["s"], m["l"]) for m in _sent(out)] == [("training", "two"), ("guard", "g2")]


def test_the_guard_log_survives_being_trimmed(pc):
    _, guard = pc
    out = io.StringIO()
    follower = pc_follow.Follower({}, out)
    guard.write_text("a\nb\nc\n")
    follower.scan_guard()
    _sent(out)
    guard.write_text("b\nc\nd\n")
    follower.guard_mtime = None
    follower.scan_guard()
    assert [m["l"] for m in _sent(out)] == ["d"]


def test_a_runaway_log_is_cut_and_says_so(pc, monkeypatch):
    monkeypatch.setattr(pc_follow, "MAX_PER_SECOND", 2)
    now = [100.0]
    monkeypatch.setattr(pc_follow.time, "monotonic", lambda: now[0])
    out = io.StringIO()
    follower = pc_follow.Follower({}, out)
    for i in range(5):
        follower.emit("guard", str(i))
    assert [m["l"] for m in _sent(out)] == ["0", "1"]
    now[0] += 1
    follower.new_window()
    assert [m["l"] for m in _sent(out)] == ["(3 lines skipped: too many at once)"]


def test_secrets_are_removed():
    own = ["configured-secret-value"]
    text = logs.redact("Authorization: Bearer abcdefghij1234 and configured-secret-value and "
                       "TRAVELNET_API_KEY=hunter2hunter2 https://me:pw12345@host/x?token=zzzz9999&a=1", own)
    for secret in ("abcdefghij1234", "configured-secret-value", "hunter2hunter2", "pw12345", "zzzz9999"):
        assert secret not in text
    assert text.endswith("&a=1")
    assert logs.redact('[GIN] 200 | 4.2s | POST "/api/chat"', own) == '[GIN] 200 | 4.2s | POST "/api/chat"'


def test_the_store_pages_prunes_and_survives_a_restart(tmp_path):
    store = logs.LogStore(tmp_path, max_lines=3)
    store.add([("pc", "old", None)], now=T0)
    store.add([("guard", str(i), None) for i in range(2)], now=T0 + timedelta(days=8))
    store.prune(now=T0 + timedelta(days=8))
    first = store.view(0, 10)
    assert [e["l"] for e in first["lines"]] == ["0", "1"]
    store.add([("guard", "2", None), ("guard", "3", None)], now=T0 + timedelta(days=8))
    assert [e["l"] for e in store.view(first["latest"], 1)["lines"]] == ["2"]
    assert [e["l"] for e in logs.LogStore(tmp_path, max_lines=3).view(0, 10)["lines"]] == ["1", "2", "3"]
    assert store.view(first["latest"] + 10**9, 10)["reset"] is True


def test_the_collector_keeps_redacted_lines_and_cursors(tmp_path):
    store = logs.LogStore(tmp_path)
    collector = logs.Collector(store, connect=lambda: None)
    collector.secrets = ["configured-secret-value"]
    collector.handle({"s": "ollama", "l": "key configured-secret-value", "t": "2027-01-03T10:00:00.123456789Z",
                      "k": "docker:ollama", "c": "2027-01-03T10:00:00.123456789Z"})
    collector.handle({"s": "training", "l": "x", "t": None, "k": "job:j", "c": 2})
    collector.handle({"drop": "job:j"})
    collector.handle({"hb": 1})
    line = store.view(0, 10)["lines"][0]
    assert (line["l"], line["t"]) == ("key [redacted]", "2027-01-03T10:00:00Z")
    assert list(store.state["cursors"]) == ["docker:ollama"]
