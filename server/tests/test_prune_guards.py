"""Prune safety: protected tables, no future cutoffs, trip data only before departure, admin token on execute."""
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from database import admin, pruning

START = datetime(2026, 6, 11)
BEFORE = "2026-06-01T00:00:00+00:00"
AFTER = "2026-09-01T00:00:00+00:00"
ADMIN = {"Authorization": "Bearer admin-token"}
UPLOAD = {"Authorization": "Bearer upload-token"}


@pytest.fixture(autouse=True)
def trip_start():
    with patch("database.pruning.first_period_start", return_value=START):
        yield


class TestValidateCutoff:
    def test_future_is_refused_for_any_table(self):
        future = (datetime.now(timezone.utc) + timedelta(days=1)).isoformat()
        with pytest.raises(ValueError, match="future"):
            pruning.validate_cutoff(future, ["cron_results"])

    def test_trip_data_before_departure_is_allowed(self):
        pruning.validate_cutoff(BEFORE, ["transactions", "location_overland"])

    def test_trip_data_after_departure_is_refused_and_names_the_tables(self):
        with pytest.raises(ValueError, match="transactions"):
            pruning.validate_cutoff(AFTER, ["transactions", "cron_results"])

    def test_log_tables_may_use_a_later_cutoff(self):
        pruning.validate_cutoff(AFTER, ["cron_results", "trigger_log"])

    def test_default_selection_counts_as_trip_data(self):
        with pytest.raises(ValueError):
            pruning.validate_cutoff(AFTER, None)

    def test_z_suffix_and_naive_strings_parse(self):
        pruning.validate_cutoff("2026-06-01T00:00:00Z", ["transactions"])
        pruning.validate_cutoff("2026-06-01T00:00:00", ["transactions"])


class TestProtectedTables:
    @pytest.mark.parametrize("t", sorted(pruning.PRUNE_PROTECTED))
    def test_protected_tables_cannot_be_validated_for_pruning(self, t):
        with pytest.raises(ValueError, match="cannot be pruned"):
            pruning.validate_tables([t])

    def test_listing_and_default_exclude_protected(self):
        assert not set(pruning.prunable_tables()) & pruning.PRUNE_PROTECTED
        assert not set(pruning.default_prune_tables()) & pruning.PRUNE_PROTECTED

    def test_reset_eligibility_is_unchanged(self):
        # TABLE_CONFIG still holds them, so the Dashboard's table reset keeps working for photo_metadata.
        assert "photo_metadata" in pruning.TABLE_CONFIG


@pytest.fixture
def client(tmp_path):
    calls = {"backup": 0, "prune": 0}

    def fake_prune(conn, cutoff, tables=None):
        calls["prune"] += 1
        return {"transactions": 0}

    def fake_backup(prefix=None, suffix=None):
        calls["backup"] += 1
        return tmp_path / "x.db"

    class Conn:
        def __enter__(self): return None
        def __exit__(self, *a): return False

    app = FastAPI()
    app.include_router(admin.router, prefix="/database")
    with patch("auth.settings") as s, patch.object(admin, "prune_before", fake_prune), \
            patch.object(admin, "backup_db", fake_backup), patch.object(admin, "get_conn", lambda **k: Conn()), \
            patch.object(admin, "get_prune_counts", lambda *a, **k: {"transactions": 0}):
        s.admin_token = "admin-token"
        s.upload_token = "upload-token"
        with TestClient(app) as c:
            yield c, calls


def body(cutoff, tables):
    return {"cutoff": cutoff, "tables": tables}


def test_execute_needs_the_admin_token(client):
    c, calls = client
    assert c.post("/database/prune/execute", json=body(BEFORE, ["transactions"]), headers=UPLOAD).status_code == 401
    assert c.post("/database/prune/execute", json=body(BEFORE, ["transactions"])).status_code == 401
    assert calls == {"backup": 0, "prune": 0}


def test_execute_with_admin_token_and_safe_cutoff_backs_up_then_prunes(client):
    c, calls = client
    r = c.post("/database/prune/execute", json=body(BEFORE, ["transactions"]), headers=ADMIN)
    assert r.status_code == 200 and calls == {"backup": 1, "prune": 1}


def test_execute_refuses_a_late_cutoff_before_backing_up(client):
    c, calls = client
    r = c.post("/database/prune/execute", json=body(AFTER, ["transactions"]), headers=ADMIN)
    assert r.status_code == 400 and "before the trip started" in r.json()["detail"]
    assert calls == {"backup": 0, "prune": 0}


def test_execute_refuses_protected_tables(client):
    c, calls = client
    r = c.post("/database/prune/execute", json=body(BEFORE, ["photo_metadata"]), headers=ADMIN)
    assert r.status_code == 400 and calls["prune"] == 0


def test_preview_applies_the_same_rules_with_the_upload_token(client):
    c, _ = client
    assert c.post("/database/prune/preview", json=body(BEFORE, ["transactions"]), headers=UPLOAD).status_code == 200
    assert c.post("/database/prune/preview", json=body(AFTER, ["transactions"]), headers=UPLOAD).status_code == 400
    assert c.post("/database/prune/preview", json=body(BEFORE, ["photo_metadata"]), headers=UPLOAD).status_code == 400


def test_prune_tables_listing_hides_protected(client):
    c, _ = client
    d = c.get("/database/prune/tables", headers=UPLOAD).json()
    assert "photo_metadata" not in d["tables"] and "photo_metadata" not in d["default"]


def test_device_event_state_is_excluded():
    assert {"derived_watch_status", "device_alert_state"} <= pruning.EXCLUDE_TABLES
