"""The day brief: local-time timeline, place familiarity, unusual spending, body vs normal."""
import sqlite3
from datetime import date, datetime, timedelta, timezone

import pytest

from database.journal import brief as B
from database.journal.table import JournalTable
from unittest.mock import patch

SCHEMA = """
CREATE TABLE places (id INTEGER PRIMARY KEY, city TEXT, locality TEXT, display_name TEXT, suburb TEXT);
CREATE TABLE transition_timezone (transitioned_at TEXT, to_tz TEXT, to_offset TEXT);
INSERT INTO transition_timezone VALUES ('2026-09-11T00:00:00Z', 'Australia/Melbourne', '+11:00');
CREATE TABLE daily_summary (date TEXT UNIQUE, city TEXT, country TEXT, steps INTEGER, distance_km REAL,
    sleep_hours REAL, spend_complete INTEGER, avg_valence REAL, mood_entries INTEGER);
CREATE TABLE known_places (id INTEGER PRIMARY KEY, label TEXT, notes TEXT, latitude REAL, longitude REAL, place_id INTEGER);
CREATE TABLE place_visits (id INTEGER PRIMARY KEY, known_place_id INTEGER, arrived_at TEXT, departed_at TEXT,
    duration_mins INTEGER, notes TEXT, superseded_by INTEGER);
CREATE TABLE photo_metadata (id INTEGER PRIMARY KEY, taken_at TEXT, is_screenshot INTEGER DEFAULT 0, is_screen_recording INTEGER DEFAULT 0);
CREATE TABLE photo_files (photo_id INTEGER PRIMARY KEY, path TEXT, hidden INTEGER NOT NULL DEFAULT 0, deleted_at TEXT);
CREATE TABLE transactions (timestamp TEXT, merchant TEXT, description TEXT, amount REAL, currency TEXT,
    amount_gbp REAL, category TEXT, is_internal INTEGER DEFAULT 0, is_interest INTEGER DEFAULT 0, state TEXT,
    sub_category TEXT, payee TEXT, payment_reference TEXT, transaction_type TEXT, transaction_detail TEXT, place_id INTEGER);
"""
DAY = "2026-10-29"            # Thursday; Melbourne local day = 2026-10-28T13:00Z .. 2026-10-29T13:00Z


@pytest.fixture
def conn(tmp_path):
    path = tmp_path / "t.db"
    c = sqlite3.connect(path); c.executescript(SCHEMA); c.commit(); c.close()

    def get_conn(*a, **k):
        c = sqlite3.connect(path); c.row_factory = sqlite3.Row; return c

    with patch("database.journal.table.get_conn", get_conn):
        JournalTable().init()
    c = get_conn(); yield c; c.close()


def visit(conn, kid, arrive, depart, minutes=None, label=None, notes=None):
    if not conn.execute("SELECT 1 FROM known_places WHERE id = ?", (kid,)).fetchone():
        conn.execute("INSERT INTO known_places VALUES (?,?,?,0,0,NULL)", (kid, label, notes))
    if minutes is None and depart:
        minutes = int((datetime.fromisoformat(depart.replace("Z", "+00:00")) - datetime.fromisoformat(arrive.replace("Z", "+00:00"))).total_seconds() // 60)
    conn.execute("INSERT INTO place_visits (known_place_id, arrived_at, departed_at, duration_mins) VALUES (?,?,?,?)",
                 (kid, arrive, depart, minutes))
    conn.commit()


def history(conn, kid, n, minutes, label, weekday_start="2026-09-14"):
    d = datetime.fromisoformat(weekday_start + "T05:00:00+00:00")
    for i in range(n):
        a = d + timedelta(days=7 * i)
        visit(conn, kid, a.strftime("%Y-%m-%dT%H:%M:%SZ"), (a + timedelta(minutes=minutes)).strftime("%Y-%m-%dT%H:%M:%SZ"), minutes, label)


def txn(conn, ts, desc, amount, cur="AUD", gbp=None, category="Food", merchant=None):
    conn.execute("INSERT INTO transactions VALUES (?,?,?,?,?,?,?,0,0,'COMPLETED',NULL,NULL,NULL,NULL,NULL,NULL)",
                 (ts, merchant, desc, -amount, cur, -(gbp if gbp is not None else amount / 2), category)); conn.commit()


def test_timeline_uses_local_times_and_marks_routine_and_home_base(conn):
    history(conn, 1, 8, 200, "Aquastar Swim School")            # routine, ~3h20 typical
    history(conn, 2, 8, 900, "Home Hostel", "2026-09-15")        # typical 15h stays: home base
    visit(conn, 1, "2026-10-29T04:14:00Z", "2026-10-29T06:52:00Z")           # 15:14 - 17:52 local
    visit(conn, 2, "2026-10-28T10:00:00Z", "2026-10-29T02:30:00Z")           # carried in from the night before
    b = B.build_brief(conn, DAY)
    text = b["text"]
    assert "15:14 - 17:52  Aquastar Swim School" in text and "ROUTINE place" in text
    assert "from the night before - 13:30  Home Hostel" in text and "HOME BASE" in text
    assert "usually ~" not in text.split("Home Hostel")[1].splitlines()[0]        # no 'usually ~15h' noise for home
    assert {p["label"] for p in b["places"]} == {"Home Hostel", "Aquastar Swim School"}


def test_routine_visit_much_shorter_than_usual_is_flagged_but_home_base_is_not(conn):
    history(conn, 1, 8, 240, "Aquastar Swim School")
    visit(conn, 1, "2026-10-29T04:00:00Z", "2026-10-29T04:50:00Z")                # 50 min vs ~4h
    assert "Aquastar Swim School: much shorter than usual" in B.build_brief(conn, DAY)["flags"]


def test_unusual_and_first_time_spending_is_flagged_with_local_amounts_first(conn):
    for i in range(30):
        txn(conn, f"2026-09-{(i % 27) + 1:02d}T05:00:00Z", f"COLES {i % 3}", 8 + (i % 5), category="Groceries")
    txn(conn, "2026-10-29T01:00:00Z", "COLES 1", 9.5, category="Groceries")
    txn(conn, "2026-10-29T02:00:00Z", "POST BALACLAVA POST SH", 55.4, gbp=29.1, category="Shopping")
    b = B.build_brief(conn, DAY)
    sp = next(s for s in b["sections"] if s["title"].startswith("Spending"))["lines"]
    assert any(l.startswith("COLES 1  A$9.50 (£4.75)") and "<--" not in l for l in sp)
    big = next(l for l in sp if "POST BALACLAVA" in l)
    assert "A$55.40 (£29.10)" in big and "large for you" in big and "first time at this merchant" in big
    assert any("POST BALACLAVA" in f for f in b["flags"]) and not any("COLES" in f for f in b["flags"])


def test_no_spend_and_incomplete_data_say_so(conn):
    assert "No spending recorded (transactions for this period may not be uploaded yet)" in B.build_brief(conn, DAY)["text"]
    conn.execute("INSERT INTO daily_summary (date, spend_complete) VALUES (?, 1)", (DAY,)); conn.commit()
    t = B.build_brief(conn, DAY)["text"]
    assert "No spending recorded\n" in t + "\n" and "may not be uploaded" not in t


def test_body_is_compared_with_the_last_four_weeks(conn):
    for i in range(1, 15):
        d = (date.fromisoformat(DAY) - timedelta(days=i)).isoformat()
        conn.execute("INSERT INTO daily_summary (date, steps, distance_km, sleep_hours) VALUES (?,?,?,?)",
                     (d, 10000 + (i % 3) * 200, 8.0 + (i % 3) * 0.1, 7.5 + (i % 2) * 0.2))
    conn.execute("INSERT INTO daily_summary (date, steps, distance_km, sleep_hours, city, country) VALUES (?,?,?,?,?,?)",
                 (DAY, 2500, 8.1, 7.6, "Melbourne", "Australia")); conn.commit()
    b = B.build_brief(conn, DAY)
    assert any("Steps: 2,500" in l and "unusually low" in l for s in b["sections"] for l in s["lines"])
    assert not any("Sleep" in f for f in b["flags"]) and "Melbourne, Australia" in b["text"]


def test_earlier_entries_mentioning_a_place_are_surfaced(conn):
    history(conn, 1, 6, 200, "Aquastar Swim School")
    visit(conn, 1, "2026-10-29T04:00:00Z", "2026-10-29T07:00:00Z")
    for i, (d, t) in enumerate([("2026-10-01", "Taught at Aquastar all afternoon"), ("2026-10-20", "Nothing about it")]):
        conn.execute("INSERT INTO journal_entries (id, ts_utc, local_date, source, provenance, text, covers_start, covers_end) "
                     "VALUES (?,?,?,?,?,?,?,?)", (f"e{i}", f"{d}T10:00:00Z", d, "quick", "contemporaneous", t, d, d))
    conn.commit()
    assert 'earlier entry (2026-10-01) mentions it: "Taught at Aquastar all afternoon"' in B.build_brief(conn, DAY)["text"]


def test_place_notes_are_included_and_empty_day_is_handled(conn):
    visit(conn, 1, "2026-10-29T04:00:00Z", "2026-10-29T05:00:00Z", label="Cafe X", notes="my usual coffee spot")
    b = B.build_brief(conn, DAY)
    assert "note: my usual coffee spot" in b["text"] and b["places"] == [{"id": 1, "label": "Cafe X", "notes": "my usual coffee spot"}]
    empty = B.build_brief(conn, "2026-10-20")
    assert "No known-place visits recorded." in empty["text"] and empty["flags"] == []


def test_brief_mentions_how_many_photos_were_taken_and_when_excluding_hidden_and_screenshots(conn):
    for pid, ts, shot, hidden in [(1, "2026-10-29T01:30:00Z", 0, 0), (2, "2026-10-29T08:00:00Z", 0, 0),
                                  (3, "2026-10-29T05:00:00Z", 1, 0), (4, "2026-10-29T06:00:00Z", 0, 1)]:
        conn.execute("INSERT INTO photo_metadata (id, taken_at, is_screenshot) VALUES (?,?,?)", (pid, ts, shot))
        conn.execute("INSERT INTO photo_files (photo_id, path, hidden) VALUES (?,?,?)", (pid, f"{pid}.jpg", hidden))
    conn.commit()
    b = B.build_brief(conn, DAY)
    assert "Photos taken: 2, between 12:30 and 19:00 local time" in b["text"]   # AEDT = UTC+11
    assert [p["id"] for p in b["photos"]] == [1, 2]                             # what the interview modal can show
    assert b["timezone"] == "Australia/Melbourne"                                # so it can show times as local
    assert not any("Photos taken" in l for sec in B.build_brief(conn, "2026-10-20")["sections"] for l in sec["lines"])


def test_spend_line_includes_description_payee_reference_and_place(conn):
    conn.execute("INSERT INTO places (id, display_name, locality) VALUES (1, 'Nomads Hostel, 1 Road, St Kilda, Victoria', 'St Kilda')")
    conn.execute("""INSERT INTO transactions (timestamp, merchant, description, amount, currency, amount_gbp, category,
        payee, payment_reference, place_id) VALUES (?, NULL, 'Card purchase 1234', -42.5, 'AUD', -21.0, 'Misc',
        'ACME PTY', 'Invoice 77', 1)""", (f"{DAY}T03:00:00Z",))
    t = B.spending(conn, DAY, f"{DAY}T00:00:00Z", f"{DAY}T13:00:00Z")[0]
    assert "payee: ACME PTY" in t["detail"] and "reference: Invoice 77" in t["detail"]
    assert "at place: St Kilda" in t["detail"]
    assert "description" not in t["detail"]   # already shown as the headline


def test_generic_bank_boilerplate_is_left_out_of_spend_detail(conn):
    conn.execute("""INSERT INTO transactions (timestamp, merchant, amount, currency, amount_gbp, category,
        transaction_type, transaction_detail, sub_category) VALUES (?, 'CVS', -5, 'USD', -4, 'Health',
        'DEBIT', 'CARD_PAYMENT', 'Pharmacy')""", (f"{DAY}T03:00:00Z",))
    t = B.spending(conn, DAY, f"{DAY}T00:00:00Z", f"{DAY}T13:00:00Z")[0]
    assert t["detail"] == "sub-category: Pharmacy"


def test_interview_photos_carry_the_current_ok_description(conn):
    conn.execute("CREATE TABLE photo_descriptions (photo_id INTEGER, status TEXT, summary TEXT, is_current INTEGER)")
    for pid in (1, 2, 3):
        conn.execute("INSERT INTO photo_metadata (id, taken_at) VALUES (?, ?)", (pid, f"2026-10-29T0{pid}:00:00Z"))
        conn.execute("INSERT INTO photo_files (photo_id, path, hidden) VALUES (?, ?, 0)", (pid, f"{pid}.jpg"))
    conn.execute("INSERT INTO photo_descriptions VALUES (1, 'ok', 'A pier at dusk.', 1)")
    conn.execute("INSERT INTO photo_descriptions VALUES (2, 'flagged', 'Not shown.', 1)")
    conn.commit()
    got = {p["id"]: p["description"] for p in B.brief_photos(conn, "2026-10-28T13:00:00Z", "2026-10-29T13:00:00Z")}
    assert got == {1: "A pier at dusk.", 2: None, 3: None}


# ---- travel days: steps only count walking ---------------------------------------------------------------------

def _fixes(conn, start_utc, minutes, motion='["driving"]', step_km=0.5):
    """One phone fix a minute heading east, from start_utc (a bus at ~30 km/h)."""
    conn.execute("CREATE TABLE IF NOT EXISTS location_overland (timestamp TEXT, latitude REAL, longitude REAL, motion TEXT)")
    t0 = datetime.fromisoformat(start_utc.replace("Z", "+00:00"))
    for i in range(minutes + 1):
        conn.execute("INSERT INTO location_overland VALUES (?,?,?,?)",
                     ((t0 + timedelta(minutes=i)).strftime("%Y-%m-%dT%H:%M:%SZ"), -37.8, 144.0 + i * step_km / 88.0, motion))
    conn.commit()


def _baseline_steps(conn, today_steps):
    for i in range(1, 15):
        d = (date.fromisoformat(DAY) - timedelta(days=i)).isoformat()
        conn.execute("INSERT INTO daily_summary (date, steps, distance_km, sleep_hours) VALUES (?,?,?,?)",
                     (d, 10000 + (i % 3) * 200, 8.0 + (i % 3) * 0.1, 7.5))
    conn.execute("INSERT INTO daily_summary (date, steps, distance_km, sleep_hours, city, country) VALUES (?,?,?,?,?,?)",
                 (DAY, today_steps, 1.2, 7.5, "Alice Springs", "Australia")); conn.commit()


def test_a_long_bus_day_says_so_and_low_steps_are_not_a_stand_out(conn):
    _fixes(conn, "2026-10-28T20:00:00Z", 300)                       # 5 h in a vehicle, ~150 km
    _baseline_steps(conn, 1500)
    b = B.build_brief(conn, DAY)
    travel_lines = next(s["lines"] for s in b["sections"] if s["title"] == "Travel")
    assert "In a vehicle (bus, car or train) about 5 h 00 min, roughly 150 km" in travel_lines[0]
    assert any(f.startswith("Travel day:") and "not about being inactive" in f for f in b["flags"])
    steps = next(l for s in b["sections"] for l in s["lines"] if l.startswith("Steps:"))
    assert "walking only" in steps and "as expected: much of the day was spent travelling" in steps
    assert not any("unusually low" in f for f in b["flags"])


def test_low_steps_on_an_ordinary_day_are_still_flagged(conn):
    _baseline_steps(conn, 1500)
    b = B.build_brief(conn, DAY)
    assert any("Steps: 1,500" in f and "unusually low" in f for f in b["flags"])
    assert not any(s["title"] == "Travel" for s in b["sections"])


def test_a_short_taxi_ride_and_non_driving_fixes_are_not_travel(conn):
    _fixes(conn, "2026-10-28T20:00:00Z", 20)                        # 20 min: under the threshold
    _fixes(conn, "2026-10-29T01:00:00Z", 240, motion='["walking"]')  # walking fixes never count as a vehicle
    b = B.build_brief(conn, DAY)
    assert not any(s["title"] == "Travel" for s in b["sections"]) and not any("Travel day" in f for f in b["flags"])


def test_gps_jumps_and_long_gaps_do_not_count_as_vehicle_time(conn):
    _fixes(conn, "2026-10-28T20:00:00Z", 60, step_km=20)             # 1200 km/h between fixes: a jump, not a bus
    conn.execute("INSERT INTO location_overland VALUES ('2026-10-29T02:00:00Z', -37.8, 144.0, '[\"driving\"]')")
    conn.execute("INSERT INTO location_overland VALUES ('2026-10-29T05:00:00Z', -37.9, 144.5, '[\"driving\"]')")  # 3 h gap
    conn.commit()
    assert B.travel(conn, "2026-10-28T13:00:00Z", "2026-10-29T13:00:00Z")["vehicle_hours"] == 0


def test_a_flight_makes_a_travel_day_too(conn):
    conn.execute("CREATE TABLE flights (origin_city TEXT, destination_city TEXT, origin_iata TEXT, destination_iata TEXT, "
                 "departed_at TEXT, arrived_at TEXT, duration_mins INTEGER)")
    conn.execute("INSERT INTO flights VALUES ('Melbourne', 'Auckland', 'MEL', 'AKL', '2026-10-29T01:00:00Z', '2026-10-29T04:30:00Z', 210)")
    _baseline_steps(conn, 2000); conn.commit()
    b = B.build_brief(conn, DAY)
    assert "Flight: Melbourne to Auckland, 3 h 30 min" in b["text"]
    assert any(f.startswith("Travel day:") for f in b["flags"])


def test_missing_location_and_flight_tables_do_not_break_the_brief(conn):
    t = B.travel(conn, "2026-10-28T13:00:00Z", "2026-10-29T13:00:00Z")
    assert t["lines"] == [] and not B.is_travel_day(t)
