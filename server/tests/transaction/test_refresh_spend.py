"""Adding ledger rows recalculates the daily spend of the days they fall on."""
import sqlite3
from unittest.mock import patch

import pytest

from scheduled_tasks import refresh_spend


@pytest.fixture
def db():
    c = sqlite3.connect(":memory:")
    c.execute("CREATE TABLE transactions (timestamp TEXT)")
    c.execute("CREATE TABLE daily_summary (date TEXT, utc_start TEXT, utc_end TEXT)")
    for d in range(1, 11):
        c.execute("INSERT INTO daily_summary VALUES (?, ?, ?)",
                  (f"2026-07-{d:02d}", f"2026-07-{d:02d}T04:00:00Z", f"2026-07-{d + 1:02d}T04:00:00Z"))
    c.execute("INSERT INTO transactions VALUES ('2026-07-01T12:00:00Z')")
    return c


def test_only_the_days_of_new_rows_are_picked_in_local_time(db):
    db.execute("INSERT INTO transactions VALUES ('2026-07-06T02:00:00Z')")      # still the 5th locally
    assert refresh_spend.days_to_refresh(db, 1) == ["2026-07-05"]


def test_an_upload_also_covers_its_period_and_the_days_around_it(db):
    assert refresh_spend.days_to_refresh(db, 1, "2026-07-05", "2026-07-06") == [f"2026-07-{d:02d}" for d in range(3, 9)]


def test_refresh_recalculates_each_day_and_never_raises(db):
    done = []
    with patch.object(refresh_spend, "get_conn", return_value=db), \
         patch.object(refresh_spend.TRANSACTIONS_DOMAIN.__class__, "upsert_for_date", lambda self, d: done.append(d)):
        assert refresh_spend.refresh(0) == ["2026-07-01"] and done == ["2026-07-01"]
    with patch.object(refresh_spend, "get_conn", side_effect=sqlite3.OperationalError("locked")):
        assert refresh_spend.refresh(0) == [] and refresh_spend.mark() is None
