import sqlite3
from datetime import date
from unittest import mock

from scheduled_tasks import weekly_spend_story as ws


def make(tmp_path):
    c = sqlite3.connect(tmp_path / "t.db"); c.row_factory = sqlite3.Row
    c.executescript("""
      CREATE TABLE places (id INTEGER, country TEXT);
      CREATE TABLE transactions (timestamp TEXT, amount_gbp REAL, merchant TEXT, description TEXT, category TEXT, is_internal INTEGER, place_id INTEGER);
      INSERT INTO places VALUES (1, 'Australia');
    """)
    for i in range(1, 29):   # 28 earlier days at 10 each
        c.execute("INSERT INTO transactions VALUES (?, -10, 'Coles', NULL, 'Groceries', 0, 1)", (f"2026-11-{i:02d}T10:00:00Z",))
    c.execute("INSERT INTO transactions VALUES ('2026-11-30T10:00:00Z', -90, 'Flight', NULL, 'Travel', 0, 1)")
    c.execute("INSERT INTO transactions VALUES ('2026-11-30T11:00:00Z', -500, 'Own account', NULL, 'Transfers', 1, 1)")
    c.execute("INSERT INTO transactions VALUES ('2026-11-29T11:00:00Z', 200, 'Salary', NULL, 'Income', 0, 1)")
    c.execute("ALTER TABLE transactions ADD COLUMN state TEXT")
    c.commit()
    return c


def test_window_ends_at_latest_data_and_excludes_transfers_and_income(tmp_path):
    f = ws.build_facts(make(tmp_path), date(2026, 12, 7))
    assert f["week"] == {"from": "2026-11-24", "to": "2026-11-30"} and f["data_age_days"] == 7
    assert f["spent_gbp"] == 140.0  # five days at 10 plus the flight; income and own-account transfer excluded
    assert f["by_country"][0]["country"] == "Australia"
    assert [b["merchant"] for b in f["biggest"]][0] == "Flight"


def test_unusual_day_flagged_and_pace_withheld_when_stale(tmp_path):
    f = ws.build_facts(make(tmp_path), date(2026, 12, 7))
    assert f["unusual_days"] and f["unusual_days"][0]["date"] == "2026-11-30"
    assert "month_pace" not in f


def test_pace_offered_when_fresh(tmp_path):
    f = ws.build_facts(make(tmp_path), date(2026, 12, 1))
    p = f["month_pace"]
    assert p["days_in_month"] == 30 and p["days_elapsed"] == 30 and p["projected_month_gbp"] == p["month_to_date_gbp"]


def test_empty_and_off(tmp_path):
    c = sqlite3.connect(tmp_path / "e.db"); c.row_factory = sqlite3.Row
    c.execute("CREATE TABLE transactions (timestamp TEXT)")
    assert ws.build_facts(c, date(2026, 12, 7)) is None
    with mock.patch.object(ws, "feature_on", return_value=False), mock.patch.object(ws, "get_conn") as g:
        assert ws.run_spend_story()["status"] == "skipped"
    g.assert_not_called()


def test_registered_and_scheduled():
    from pathlib import Path
    from config.schedules import SCHEDULE_CONFIGS
    src = (Path(__file__).parent.parent / "app" / "deployments.py").read_text()
    assert "from scheduled_tasks.weekly_spend_story import weekly_spend_story_flow" in src and '"weekly-spend-story":' in src
    assert SCHEDULE_CONFIGS["weekly-spend-story"][0] == "30 8 * * 1"
