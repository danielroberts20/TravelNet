from datetime import datetime, timezone

from metadata.system_status import AMBER, OK, RED, UNKNOWN, Source, build_status, classify

NOW = datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc)


def test_classify_thresholds():
    assert classify("2026-12-18T11:00:00Z", 6, 24, NOW) == (OK, 1.0)
    assert classify("2026-12-18T04:00:00Z", 6, 24, NOW)[0] == AMBER
    assert classify("2026-12-17T10:00:00Z", 6, 24, NOW)[0] == RED


def test_never_seen_or_garbage_is_unknown():
    assert classify(None, 6, 24, NOW)[0] == UNKNOWN
    assert classify("not a date", 6, 24, NOW)[0] == UNKNOWN


def test_overall_is_worst_and_unknown_does_not_colour(monkeypatch):
    import metadata.system_status as ss
    from contextlib import contextmanager

    @contextmanager
    def fake_conn(read_only=True):
        yield None

    monkeypatch.setattr(ss, "get_conn", fake_conn)
    monkeypatch.setattr(ss, "capture_policy_for", lambda *a, **k: type("P", (), {"mode": "full"})())

    def src(key, last):
        return Source(key, key, lambda c: last, lambda p: (6.0, 24.0))

    out = build_status(NOW, (src("a", "2026-12-18T11:00:00Z"), src("b", None)))
    assert out["state"] == OK
    out = build_status(NOW, (src("a", "2026-12-18T04:00:00Z"), src("b", "2026-12-18T11:00:00Z")))
    assert out["state"] == AMBER
    out = build_status(NOW, (src("a", "2026-12-16T04:00:00Z"), src("b", "2026-12-18T04:00:00Z")))
    assert out["state"] == RED


def test_broken_source_is_unknown_not_fatal(monkeypatch):
    import metadata.system_status as ss
    from contextlib import contextmanager

    @contextmanager
    def fake_conn(read_only=True):
        yield None

    monkeypatch.setattr(ss, "get_conn", fake_conn)
    monkeypatch.setattr(ss, "capture_policy_for", lambda *a, **k: type("P", (), {"mode": "full"})())

    def boom(conn):
        raise RuntimeError("no table")

    out = build_status(NOW, (Source("x", "x", boom, lambda p: (1.0, 2.0)),))
    assert out["sources"][0]["state"] == UNKNOWN and out["state"] == OK
