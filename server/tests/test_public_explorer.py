"""
test_public_explorer.py — the public website's Explorer file (public/explorer.py) and its flow.

The validator is the privacy backstop for a file that is committed to a public repo, so most tests here check
that something which must never be published is refused: a recent week, a thin week, a city, an amount, an
unknown key, a private feature, an oversized file.
"""
import json
import re
import sqlite3
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

from public.explorer import (
    LAG_DAYS, MAX_BYTES, MIN_DAYS, build_public_explorer, last_publishable_week, validate_public_explorer,
)

APP = Path(__file__).resolve().parents[1] / "app"
TODAY = date(2026, 3, 30)          # a Monday; the newest publishable week then starts 2026-03-16
NOW = datetime(2026, 3, 30, 9, 50, tzinfo=timezone.utc)


def _db(days: list[dict], txns: list[tuple] = (), corr: list[tuple] = ()) -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute("""CREATE TABLE daily_summary (date TEXT UNIQUE, utc_start TEXT, utc_end TEXT, country_code TEXT,
        was_in_transit INTEGER, health_complete INTEGER, steps REAL, distance_km REAL, active_energy_kcal REAL,
        sleep_hours REAL, location_complete INTEGER, distinct_places REAL, new_places_visited INTEGER,
        movement_entropy REAL, spend_complete INTEGER, spend_gbp REAL, weather_complete INTEGER, temp_avg_c REAL,
        precipitation_mm REAL, city TEXT, region TEXT, resting_hr REAL, avg_valence REAL)""")
    conn.execute("""CREATE TABLE transactions (category TEXT, amount_gbp REAL, is_internal INTEGER,
        is_interest INTEGER, state TEXT, timestamp TEXT)""")
    conn.execute("CREATE TABLE ml_runs (id INTEGER PRIMARY KEY, model TEXT, status TEXT)")
    conn.execute("""CREATE TABLE ml_feature_correlations (run_id INTEGER, view TEXT, lag INTEGER, feature_x TEXT,
        feature_y TEXT, spearman_rho REAL, n_eff REAL, robust INTEGER)""")
    for d in days:
        conn.execute(f"INSERT INTO daily_summary ({', '.join(d)}) VALUES ({', '.join('?' * len(d))})", tuple(d.values()))
    conn.executemany("INSERT INTO transactions VALUES (?, ?, ?, ?, ?, ?)", txns)
    if corr:
        conn.execute("INSERT INTO ml_runs VALUES (1, 'feature_correlations', 'success')")
        conn.executemany("INSERT INTO ml_feature_correlations VALUES (1, ?, ?, ?, ?, ?, ?, ?)", corr)
    return conn


def _day(d: date, country="AU", **over) -> dict:
    row = {
        "date": d.isoformat(), "utc_start": f"{d.isoformat()}T00:00:00Z",
        "utc_end": f"{(d + timedelta(days=1)).isoformat()}T00:00:00Z", "country_code": country,
        "was_in_transit": 0, "health_complete": 1, "steps": 10_040, "distance_km": 7.46,
        "active_energy_kcal": 512, "sleep_hours": 7.24, "location_complete": 1, "distinct_places": 3,
        "new_places_visited": 1, "movement_entropy": 1.234, "spend_complete": 1, "spend_gbp": 40.0,
        "weather_complete": 1, "temp_avg_c": 21.26, "precipitation_mm": 1.04,
        "city": "Secret City", "region": "Secret Region", "resting_hr": 55, "avg_valence": 0.3,
    }
    row.update(over)
    return row


def _weeks(first_monday: date, n: int, **over) -> list[dict]:
    return [_day(first_monday + timedelta(days=i), **over) for i in range(7 * n)]


def _build(conn, travel=None):
    return build_public_explorer(conn, TODAY, travel or {}, now=NOW)


# --------------------------------------------------------------------------- the publishing window

def test_last_publishable_week_is_at_least_lag_days_old():
    monday = last_publishable_week(TODAY)
    assert monday == date(2026, 3, 16) and monday.weekday() == 0
    assert (TODAY - (monday + timedelta(days=6))).days >= LAG_DAYS
    # One day later the window does not move until another full week has passed.
    assert last_publishable_week(TODAY + timedelta(days=1)) == monday


def test_recent_weeks_are_left_out():
    days = _weeks(date(2026, 3, 2), 4)          # weeks of 2, 9, 16 and 23 March
    doc = _build(_db(days))
    assert [w["week_start"] for w in doc["weeks"]] == ["2026-03-02", "2026-03-09", "2026-03-16"]
    assert doc["through_week"] == "2026-03-16"


# --------------------------------------------------------------------------- weekly maths

def test_weekly_means_are_rounded():
    doc = _build(_db(_weeks(date(2026, 3, 2), 1)))
    wk = doc["weeks"][0]
    assert wk["steps"] == 10_000 and wk["distance_km"] == 7.5 and wk["active_energy_kcal"] == 510
    assert wk["sleep_hours"] == 7.2 and wk["temp_avg_c"] == 21.3 and wk["movement_entropy"] == 1.23
    assert wk["new_places"] == 7 and wk["travel_days"] == 0 and wk["days"] == 7
    assert wk["cells_a_day"] == 3 and "distinct_places" not in wk     # 111 m cells, named as such
    assert wk["country_code"] == "AU"


def test_country_codes_are_published_upper_case():
    doc = _build(_db(_weeks(date(2026, 3, 2), 1, country="au")))
    assert doc["weeks"][0]["country_code"] == "AU" and doc["countries"][0]["country_code"] == "AU"
    assert validate_public_explorer(doc, TODAY) == []


def test_a_domain_needs_min_days_complete():
    days = _weeks(date(2026, 3, 2), 1)
    for d in days[: 7 - (MIN_DAYS - 1)]:          # leave only MIN_DAYS - 1 health-complete days
        d["health_complete"] = 0
    wk = _build(_db(days))["weeks"][0]
    assert wk["health_days"] == MIN_DAYS - 1
    assert wk["steps"] is None and wk["sleep_hours"] is None and wk["distance_km"] is None
    assert wk["temp_avg_c"] is not None             # other domains are unaffected


def test_private_columns_never_reach_the_file():
    text = json.dumps(_build(_db(_weeks(date(2026, 3, 2), 2), txns=[("Groceries", -30, 0, 0, "COMPLETED", "2026-03-03T10:00:00Z")])))
    for secret in ("Secret City", "Secret Region", "resting_hr", "avg_valence", "spend_gbp", "amount", "40.0"):
        assert secret not in text


# --------------------------------------------------------------------------- spending

def test_spend_is_an_index_not_an_amount():
    days = _weeks(date(2026, 3, 2), 2)
    for d in days[7:]:
        d["spend_gbp"] = 80.0                     # the second week costs twice the first
    weeks = _build(_db(days))["weeks"]
    assert [w["spend_index"] for w in weeks] == [67, 133]   # base = 60 a day
    assert all(isinstance(w["spend_index"], int) for w in weeks)


def test_country_spend_index_needs_two_weeks_of_data():
    days = _weeks(date(2026, 2, 23), 2, country="NZ") + _weeks(date(2026, 3, 9), 1, country="FJ")
    countries = {c["country_code"]: c for c in _build(_db(days))["countries"]}
    assert countries["NZ"]["days"] == 14 and countries["NZ"]["spend_index"] == 100
    assert countries["FJ"]["days"] == 7 and countries["FJ"]["spend_index"] is None


def test_categories_are_folded_shares_of_spending_only():
    txns = [
        ("Groceries", -60, 0, 0, "COMPLETED", "2026-03-03T10:00:00Z"),
        ("Food & Dining", -30, 0, 0, None, "2026-03-04T10:00:00Z"),
        ("Transfers", -10, 0, 0, "COMPLETED", "2026-03-05T10:00:00Z"),        # not spending by category: left out
        ("Friends & Family", -10, 0, 0, "COMPLETED", "2026-03-05T10:30:00Z"), # folded into Other
        ("Income", 500, 0, 0, "COMPLETED", "2026-03-05T11:00:00Z"),           # not spending
        ("Shopping", -99, 1, 0, "COMPLETED", "2026-03-05T12:00:00Z"),         # internal: left out
        ("Shopping", -99, 0, 0, "REVERTED", "2026-03-05T13:00:00Z"),          # failed: left out
        ("Groceries", -99, 0, 0, "COMPLETED", "2026-03-27T10:00:00Z"),        # too recent: left out
    ]
    doc = _build(_db(_weeks(date(2026, 3, 2), 1), txns=txns))
    cats = {c["category"]: c["share_pct"] for c in doc["categories"]}
    assert cats == {"Groceries": 60, "Eating out": 30, "Other": 10}
    assert doc["categorised_pct"] == 91                 # 100 of the 110 spent is categorised spending


def test_uncategorised_cash_and_transfers_are_not_shares():
    txns = [
        ("Groceries", -50, 0, 0, "COMPLETED", "2026-03-03T10:00:00Z"),
        (None, -30, 0, 0, "COMPLETED", "2026-03-03T11:00:00Z"),               # not categorised yet
        ("", -5, 0, 0, "COMPLETED", "2026-03-03T11:30:00Z"),
        ("Cash Withdrawal", -10, 0, 0, "COMPLETED", "2026-03-04T10:00:00Z"),
        ("Transfers", -5, 0, 0, "COMPLETED", "2026-03-04T11:00:00Z"),
    ]
    doc = _build(_db(_weeks(date(2026, 3, 2), 1), txns=txns))
    assert doc["categories"] == [{"category": "Groceries", "share_pct": 100}]
    assert doc["categorised_pct"] == 50
    assert validate_public_explorer(doc, TODAY) == []


def test_nothing_categorised_gives_no_shares():
    doc = _build(_db(_weeks(date(2026, 3, 2), 1), txns=[(None, -30, 0, 0, "COMPLETED", "2026-03-03T11:00:00Z")]))
    assert doc["categories"] == [] and doc["categorised_pct"] is None


# --------------------------------------------------------------------------- correlations and legs

def test_only_public_correlations_are_published():
    corr = [
        ("day_to_day", 0, "steps", "sleep_hours", 0.312, 80.4, 1),
        ("day_to_day", 0, "steps", "avg_hrv_ms", 0.5, 80, 1),        # HRV is private
        ("day_to_day", 0, "avg_valence", "temp_avg_c", 0.5, 80, 1),  # mood is private
        ("day_to_day", 1, "steps", "sleep_hours", 0.2, 80, 0),       # only lag 0
        ("raw", 0, "steps", "sleep_hours", 0.9, 80, 0),              # only the day-to-day view
    ]
    out = _build(_db(_weeks(date(2026, 3, 2), 1), corr=corr))["correlations"]
    assert out == [{"a": "steps", "b": "sleep_hours", "rho": 0.31, "n_eff": 80, "robust": True}]


def test_legs_are_clipped_to_published_weeks():
    travel = {"legs": [
        {"id": "nz", "name": "New Zealand", "emoji": "🇳🇿", "stopover": False,
         "planned": {"arrival": "2026-02-25", "departure": "2026-03-10"}},
        {"id": "fj", "name": "Fiji", "emoji": "🇫🇯", "stopover": True, "planned": {"arrival": "2026-03-11"}},
        {"id": "ca", "name": "Canada", "emoji": "🇨🇦", "stopover": False, "planned": {"arrival": "2027-01-01"}},
    ]}
    legs = {l["id"]: l for l in _build(_db(_weeks(date(2026, 3, 2), 3)), travel)["legs"]}
    assert (legs["nz"]["first_week"], legs["nz"]["last_week"]) == ("2026-02-23", "2026-03-09")
    assert (legs["fj"]["first_week"], legs["fj"]["last_week"]) == ("2026-03-09", "2026-03-16")
    assert legs["ca"]["first_week"] is None and legs["ca"]["last_week"] is None
    assert not any(re.search(r"arrival|departure|planned|actual", k) for l in legs.values() for k in l)


# --------------------------------------------------------------------------- the validator

def _valid_doc() -> dict:
    doc = _build(_db(_weeks(date(2026, 3, 2), 2),
                     txns=[("Groceries", -30, 0, 0, "COMPLETED", "2026-03-03T10:00:00Z")],
                     corr=[("day_to_day", 0, "steps", "temp_avg_c", 0.2, 50, 0)]),
                 {"legs": [{"id": "au", "name": "Australia", "emoji": "🇦🇺", "planned": {"arrival": "2026-03-01"}}]})
    assert validate_public_explorer(doc, TODAY) == []
    return doc


def test_a_real_build_validates():
    _valid_doc()


@pytest.mark.parametrize("mutate, expect", [
    (lambda d: d["weeks"][0].update(city="Secret City"), "allow-list"),
    (lambda d: d["weeks"][0].update(latitude=-37.8), "allow-list"),
    (lambda d: d.update(spend_gbp=1234.5), "unknown top-level"),
    (lambda d: d["countries"][0].update(amount=10), "allow-list"),
    (lambda d: d["weeks"][0].update(week_start="2026-03-23"), "too recent"),
    (lambda d: d["weeks"][0].update(week_start="2026-03-04"), "not a Monday"),
    (lambda d: d["weeks"][0].update(health_days=MIN_DAYS - 1), "complete days"),
    (lambda d: d["weeks"][0].update(country_code="Australia"), "ISO"),
    (lambda d: d["weeks"][0].update(spend_index=101.5), "whole number"),
    (lambda d: d["categories"].append({"category": "Rent at 12 Example St", "share_pct": 5}), "public list"),
    (lambda d: d["correlations"].append({"a": "steps", "b": "resting_hr", "rho": 0.1, "n_eff": 9, "robust": False}), "not public"),
    (lambda d: d["legs"][0].update(name="Flat 3, 12 Example Street"), "unexpected text"),
    (lambda d: d["legs"][0].update(first_week="2026-03-23"), "not a published week"),
    (lambda d: d.update(schema=2), "schema"),
    (lambda d: d.update(categorised_pct=140), "categorised_pct"),
    (lambda d: d["weeks"][0].update(distinct_places=3), "allow-list"),
    (lambda d: d["weeks"].extend([dict(d["weeks"][0]) for _ in range(1500)]), "cap"),
])
def test_the_validator_refuses(mutate, expect):
    doc = _valid_doc()
    mutate(doc)
    problems = validate_public_explorer(doc, TODAY)
    assert any(expect in p for p in problems), problems


def test_max_bytes_is_generous_for_a_whole_trip():
    # About 160 weeks by the end of the trip must fit comfortably.
    doc = _valid_doc()
    doc["weeks"] = [dict(doc["weeks"][0]) for _ in range(160)]
    assert len(json.dumps(doc).encode()) < MAX_BYTES / 2


# --------------------------------------------------------------------------- the flow

def test_shadow_writes_the_file_and_never_publishes(tmp_path):
    from scheduled_tasks.build_public_explorer import run_public_explorer
    calls = []
    summary = run_public_explorer(_db(_weeks(date(2026, 3, 2), 2)), TODAY, {}, push=False, out_dir=tmp_path,
                                  publish=lambda *a: calls.append(a))
    assert calls == [] and summary["pushed"] is False and summary["mode"] == "shadow"
    saved = json.loads((tmp_path / "public_explorer.json").read_text())
    assert saved["schema"] == 1 and len(saved["weeks"]) == 2


def test_live_publishes_to_the_docs_folder(tmp_path):
    from scheduled_tasks.build_public_explorer import run_public_explorer
    calls = []
    summary = run_public_explorer(_db(_weeks(date(2026, 3, 2), 2)), TODAY, {}, push=True, out_dir=tmp_path,
                                  publish=lambda path, doc, label: calls.append((path, doc["schema"])) or "Updated")
    assert calls == [("docs/public_explorer.json", 1)] and summary["pushed"] is True


def test_a_file_that_fails_validation_is_neither_written_nor_published(tmp_path, monkeypatch):
    import scheduled_tasks.build_public_explorer as mod
    monkeypatch.setattr(mod, "validate_public_explorer", lambda doc, today: ["planted problem"])
    calls = []
    with pytest.raises(ValueError, match="planted problem"):
        mod.run_public_explorer(_db(_weeks(date(2026, 3, 2), 1)), TODAY, {}, push=True, out_dir=tmp_path,
                                publish=lambda *a: calls.append(a))
    assert calls == [] and not (tmp_path / "public_explorer.json").exists()


def test_flow_is_registered_scheduled_hooked_and_off_by_default():
    from config.schedules import SCHEDULE_CONFIGS
    assert SCHEDULE_CONFIGS["build-public-explorer"][0] == "50 9 * * *"
    assert '"build-public-explorer":       build_public_explorer_flow' in (APP / "deployments.py").read_text()
    src = (APP / "scheduled_tasks" / "build_public_explorer.py").read_text()
    assert ('@flow(name="build-public-explorer", on_failure=[notify_on_completion], on_crashed=[notify_on_completion],'
            in src)
    general = (APP / "config" / "general.py").read_text()
    assert re.search(r'"PUBLIC_EXPLORER_PUSH",.*?\)\(False\)', general, re.S)
