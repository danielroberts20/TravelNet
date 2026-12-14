"""
test_period_readers.py — step 3 of the long-term refactor: the journal coverage rules, the day list, the
photo cursor start and the pruning guard follow the period a day falls in. A travel period (daily journal)
followed by a home period (weekly) is the shape this has to handle.
"""
import sqlite3
from datetime import date, datetime, timedelta, timezone
from unittest.mock import patch

import pytest
from fastapi import HTTPException

from database import pruning
from database.connection import get_conn
from database.journal import manage
from database.journal.coverage import cadence_for, counted_days, missed_streak
from database.journal.rules import DayRule, rule_for
from database.journal.table import JournalTable
from database.periods import accessor
from database.periods.table import PeriodRecord, PeriodsTable
from upload.photos import router as photos_router

SCHEMA = """
CREATE TABLE places (id INTEGER PRIMARY KEY, city TEXT, locality TEXT);
CREATE TABLE transition_timezone (transitioned_at TEXT, to_tz TEXT, to_offset TEXT);
INSERT INTO transition_timezone VALUES ('2026-09-11T00:00:00Z', 'Europe/London', '+00:00');
CREATE TABLE daily_summary (date TEXT UNIQUE, utc_start TEXT, utc_end TEXT, timezone TEXT, country TEXT, city TEXT, steps INTEGER, distance_km REAL,
    spend_gbp REAL, transaction_count INTEGER, photo_count INTEGER, temp_max_c REAL, temp_min_c REAL,
    weathercode INTEGER, sleep_hours REAL, was_in_transit INTEGER, distinct_places INTEGER,
    new_places_visited INTEGER, avg_valence REAL, mood_entries INTEGER, travel_phase TEXT, day_label TEXT);
CREATE TABLE location_unified (timestamp TEXT, latitude REAL, longitude REAL, place_id INTEGER);
CREATE TABLE known_places (id INTEGER PRIMARY KEY, label TEXT, latitude REAL, longitude REAL, place_id INTEGER);
CREATE TABLE place_visits (id INTEGER PRIMARY KEY, known_place_id INTEGER, arrived_at TEXT, departed_at TEXT,
    duration_mins INTEGER, notes TEXT, superseded_by INTEGER);
CREATE TABLE transactions (timestamp TEXT, merchant TEXT, description TEXT, amount REAL, currency TEXT, amount_gbp REAL, category TEXT,
    is_internal INTEGER DEFAULT 0, is_interest INTEGER DEFAULT 0, state TEXT);
CREATE TABLE photo_metadata (id INTEGER PRIMARY KEY, taken_at TEXT, latitude REAL, longitude REAL,
    is_screenshot INTEGER DEFAULT 0, is_screen_recording INTEGER DEFAULT 0);
CREATE TABLE photo_files (photo_id INTEGER PRIMARY KEY, path TEXT, thumb_path TEXT, width INTEGER, height INTEGER,
    hidden INTEGER NOT NULL DEFAULT 0, deleted_at TEXT);
CREATE TABLE flights (origin_city TEXT, destination_city TEXT, origin_iata TEXT, destination_iata TEXT,
    departed_at TEXT, arrived_at TEXT);
"""
TODAY = date(2026, 11, 28)          # a Saturday
TRAVEL_START = date(2026, 11, 1)    # travel 1-15 Nov (daily), home from Monday 16 Nov (weekly)


@pytest.fixture
def conn(tmp_path):
    path = tmp_path / "t.db"
    c = sqlite3.connect(path); c.executescript(SCHEMA); c.commit(); c.close()
    with patch("database.connection.DB_FILE", path), \
         patch("config.general.COUNTRY_DEPARTURE_DATES", {"UK": datetime(2026, 11, 1)}):
        JournalTable().init()      # uses database.connection.get_conn, now pointed at the file
        t = PeriodsTable()
        t.init()
        with get_conn() as c:
            c.execute("UPDATE periods SET end_date = '2026-11-15'")
        t.insert(PeriodRecord("Home", "home", "2026-11-16", journal_cadence="weekly"))
        c = get_conn()
        yield c
        c.close()


def entry(conn, id, written, start=None, end=None, provenance="contemporaneous"):
    start = start or written; end = end or start
    conn.execute("""INSERT INTO journal_entries (id, ts_utc, local_date, source, provenance, text, covers_start,
        covers_end, lag_days) VALUES (?,?,?,?,?,?,?,?,?)""",
        (id, f"{written}T10:00:00Z", written, "quick", provenance, "t", start, end,
         (date.fromisoformat(written) - date.fromisoformat(end)).days if provenance == "retro" else None))
    conn.commit()


def gaps(conn):
    return {d["date"] for d in manage.list_days(conn, "gaps", TODAY, TRAVEL_START, 3)}


class TestRules:
    def test_rule_for_uses_the_period_and_falls_back(self, conn):
        ps = accessor.list_periods(conn)
        assert rule_for(ps, date(2026, 11, 5), 3) == DayRule("daily", 3)
        assert rule_for(ps, date(2026, 11, 20), 3) == DayRule("weekly", 3)
        assert rule_for(ps, date(2026, 10, 1), 3) == DayRule("daily", 3)          # before every period

    def test_a_period_retro_limit_wins_over_the_default(self, conn):
        with get_conn() as c:
            c.execute("UPDATE periods SET journal_retro_days = 10 WHERE name = 'Home'")
        assert rule_for(accessor.list_periods(conn), date(2026, 11, 20), 3).retro_days == 10

    def test_old_periods_table_gains_the_columns(self, tmp_path):
        path = tmp_path / "old.db"
        c = sqlite3.connect(path)
        c.execute("""CREATE TABLE periods (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL,
            kind TEXT NOT NULL CHECK (kind IN ('travel','home','other')), start_date TEXT NOT NULL, end_date TEXT,
            home_country TEXT, home_timezone TEXT, capture_mode TEXT NOT NULL DEFAULT 'full',
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')), UNIQUE (name, start_date))""")
        c.execute("INSERT INTO periods (name, kind, start_date) VALUES ('Travel', 'travel', '2026-06-11')")
        c.commit(); c.close()
        with patch("database.connection.DB_FILE", path):
            PeriodsTable().init()
            with get_conn() as c:
                row = c.execute("SELECT journal_cadence, journal_retro_days FROM periods").fetchone()
                assert tuple(row) == ("daily", None)
                with pytest.raises(sqlite3.IntegrityError):
                    c.execute("UPDATE periods SET journal_cadence = 'monthly'")


class TestCoverage:
    def test_daily_period_is_unchanged(self, conn):
        entry(conn, "a", "2026-11-03")
        assert date(2026, 11, 3) in counted_days(conn, TRAVEL_START, date(2026, 11, 15), 3)
        assert date(2026, 11, 4) not in counted_days(conn, TRAVEL_START, date(2026, 11, 15), 3)

    def test_one_entry_covers_its_week_in_a_weekly_period(self, conn):
        entry(conn, "w", "2026-11-18")                    # Wednesday of Mon 16 - Sun 22
        got = counted_days(conn, date(2026, 11, 1), date(2026, 11, 28), 3)
        assert {date(2026, 11, 16) + timedelta(days=i) for i in range(7)} <= got
        assert date(2026, 11, 23) not in got

    def test_the_week_never_spreads_back_into_the_daily_period(self, conn):
        entry(conn, "w", "2026-11-16")
        got = counted_days(conn, date(2026, 11, 1), date(2026, 11, 28), 3)
        assert date(2026, 11, 15) not in got

    def test_period_retro_limit(self, conn):
        entry(conn, "late", "2026-11-12", start="2026-11-04", end="2026-11-04", provenance="retro")   # written 8 days later
        assert date(2026, 11, 4) not in counted_days(conn, TRAVEL_START, date(2026, 11, 15), 3)
        with get_conn() as c:
            c.execute("UPDATE periods SET journal_retro_days = 10 WHERE name = 'Travel'")
        assert date(2026, 11, 4) in counted_days(conn, TRAVEL_START, date(2026, 11, 15), 3)


class TestDayList:
    def test_daily_gaps_and_a_fully_empty_past_week(self, conn):
        entry(conn, "a", "2026-11-03")
        g = gaps(conn)
        assert "2026-11-03" not in g and "2026-11-04" in g and "2026-11-15" in g
        assert {f"2026-11-{16 + i}" for i in range(7)} <= g          # the finished home week 16-22 has no entry

    def test_one_entry_clears_the_whole_home_week(self, conn):
        entry(conn, "w", "2026-11-20", start="2026-11-17", end="2026-11-19")
        assert not any(f"2026-11-{16 + i}" in gaps(conn) for i in range(7))

    def test_the_current_home_week_is_not_missed_yet(self, conn):
        g = gaps(conn)
        assert not any(f"2026-11-{23 + i}" in g for i in range(6))   # Mon 23 - Fri 27: week ends 29, today is 28

    def test_an_off_period_expects_nothing(self, conn):
        with get_conn() as c:
            c.execute("UPDATE periods SET journal_cadence = 'off' WHERE name = 'Home'")
        g = gaps(conn)
        assert not any(d >= "2026-11-16" for d in g) and "2026-11-04" in g


class TestReminders:
    def test_streak_ignores_weekly_days(self, conn):
        assert missed_streak(conn, TODAY, 3) == 0

    def test_streak_still_counts_in_a_daily_period(self, conn):
        with get_conn() as c:
            c.execute("UPDATE periods SET journal_cadence = 'daily' WHERE name = 'Home'")
        assert missed_streak(conn, TODAY, 3) > 0

    def test_cadence_for(self, conn):
        assert cadence_for(conn, date(2026, 11, 5)) == "daily"
        assert cadence_for(conn, TODAY) == "weekly"


class TestPhotoCursorStart:
    def test_start_is_the_current_periods_start(self, conn):
        assert photos_router._period_start() == datetime(2026, 11, 16, tzinfo=timezone.utc)

    def test_trip_and_period_both_work(self, conn):
        for word in ("trip", "period", "PERIOD"):
            assert photos_router._parse_start(word) == datetime(2026, 11, 16, tzinfo=timezone.utc)

    def test_no_period_gives_a_clear_error(self, conn):
        with patch.object(photos_router, "get_current_period", return_value=None):
            with pytest.raises(HTTPException) as e:
                photos_router._period_start()
        assert e.value.status_code == 503


class TestPruningGuard:
    def test_the_guard_uses_the_first_period_not_the_current_one(self, conn):
        # the current travel period (the second trip) starts later; the cutoff must still be before the record began
        with patch("config.general.COUNTRY_DEPARTURE_DATES", {"UK": datetime(2026, 11, 1)}):
            PeriodsTable().insert(PeriodRecord("Second trip", "travel", "2027-03-01"))
            assert accessor.first_period_start().date() == date(2026, 11, 1)
            with pytest.raises(ValueError, match="transactions"):
                pruning.validate_cutoff("2026-12-01T00:00:00+00:00", ["transactions"])
            pruning.validate_cutoff("2026-10-01T00:00:00+00:00", ["transactions"])

    def test_no_known_start_refuses_to_prune_trip_data(self):
        with patch("database.pruning.first_period_start", return_value=None):
            with pytest.raises(ValueError, match="No period start"):
                pruning.validate_cutoff("2020-01-01T00:00:00+00:00", ["transactions"])
