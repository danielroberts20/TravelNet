"""
ml/correlations/catalogue.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The curated list of daily_summary columns that take part in the feature correlations, and the rules for when each
value can be trusted. Columns that are not listed here are left out on purpose: identifiers, text, completeness
flags, Pi and Watchdog columns, point counts, the reserved ML columns, and the columns listed in EXCLUDED below.

Gates (when a feature's value is valid on a day):
    "health:<group>"  health window closed (health_complete = 1) and no unresolved health gap in that gap group
                      (health_gaps/config.py) overlaps the day
    "health"          health window closed
    "location"        location_complete = 1
    "spend"           spend_complete = 1
    "weather"         weather_complete = 1
    "always"          any day the value is present

Change the maths or this list → bump METHOD_VERSION (stored on every run) and update the methodology docs page.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

METHOD_VERSION = "1"
MODEL_NAME = "feature_correlations"


@dataclass(frozen=True)
class Feature:
    key: str                      # daily_summary column
    label: str                    # shown in the Dashboard
    unit: str
    family: str
    gate: str
    zero_fill: Optional[str] = None   # "always": NULL means 0 on valid days; "no_transactions": 0 when no transactions
    calendar_proxy: bool = False      # mostly tracks time (season, days since arrival)


FAMILIES = ["activity", "training_load", "cardio", "overnight", "sleep", "movement", "spend", "weather", "media", "mood"]

CATALOGUE: list[Feature] = [
    Feature("steps",                    "Steps",                  "steps", "activity",      "health:activity_totals"),
    Feature("distance_km",              "Distance",               "km",    "activity",      "health:activity_totals"),
    Feature("active_energy_kcal",       "Active energy",          "kcal",  "activity",      "health:activity_totals"),
    Feature("flights_climbed",          "Flights climbed",        "flights", "activity",    "health:activity_totals"),
    Feature("workout_tss",              "Workout load (TSS)",     "TSS",   "training_load", "health", zero_fill="always"),
    Feature("ctl",                      "Fitness (CTL)",          "TSS/d", "training_load", "health"),
    Feature("tsb",                      "Form (TSB)",             "TSS/d", "training_load", "health"),
    Feature("resting_hr",               "Resting heart rate",     "bpm",   "cardio",        "health:watch_vitals"),
    Feature("avg_hrv_ms",               "HRV",                    "ms",    "cardio",        "health:watch_vitals"),
    Feature("avg_spo2_pct",             "Blood oxygen",           "%",     "cardio",        "health:watch_vitals"),
    Feature("respiratory_rate",         "Respiratory rate",       "br/min", "overnight",    "health"),
    Feature("wrist_temp_c",             "Wrist temperature",      "°C",    "overnight",     "health"),
    Feature("vo2_max",                  "VO2 max",                "ml/kg/min", "overnight", "health"),
    Feature("sleep_hours",              "Sleep",                  "h",     "sleep",         "health:sleep"),
    Feature("deep_sleep_hours",         "Deep sleep",             "h",     "sleep",         "health:sleep"),
    Feature("rem_sleep_hours",          "REM sleep",              "h",     "sleep",         "health:sleep"),
    Feature("sleep_efficiency_pct",     "Sleep efficiency",       "%",     "sleep",         "health:sleep"),
    Feature("sleep_midpoint_hr",        "Sleep midpoint",         "h from midnight", "sleep", "health:sleep"),
    Feature("movement_entropy",         "Movement entropy",       "",      "movement",      "location"),
    Feature("distinct_places",          "Places visited",         "places", "movement",     "location"),
    Feature("new_places_visited",       "New places",             "places", "movement",     "location"),
    Feature("settling_day",             "Days since arrival",     "days",  "movement",      "location", calendar_proxy=True),
    Feature("spend_normalised",         "Spend (normalised)",     "",      "spend",         "spend", zero_fill="no_transactions"),
    Feature("transaction_count",        "Transactions",           "count", "spend",         "spend"),
    Feature("temp_avg_c",               "Temperature",            "°C",    "weather",       "weather"),
    Feature("precipitation_mm",         "Rain",                   "mm",    "weather",       "weather"),
    Feature("uv_index_max",             "UV index",               "",      "weather",       "weather"),
    Feature("sunshine_duration_s",      "Sunshine",               "s",     "weather",       "weather"),
    Feature("daylight_duration_s",      "Day length",             "s",     "weather",       "weather", calendar_proxy=True),
    Feature("relative_humidity_avg_pct", "Humidity",              "%",     "weather",       "weather"),
    Feature("photo_count",              "Photos",                 "photos", "media",        "always"),
    Feature("avg_valence",              "Mood (valence)",         "",      "mood",          "always"),
]

BY_KEY = {f.key: f for f in CATALOGUE}

# Pairs related by definition. Shown greyed, hidden by default, left out of the Benjamini-Hochberg family and never
# labelled robust. Same-day (lag 0) only; at lag 1 only a feature against itself (persistence) is treated this way.
STRUCTURAL_PAIRS: frozenset[frozenset[str]] = frozenset(frozenset(p) for p in [
    ("steps", "distance_km"),
    ("workout_tss", "ctl"), ("workout_tss", "tsb"), ("ctl", "tsb"),
    ("sleep_hours", "deep_sleep_hours"), ("sleep_hours", "rem_sleep_hours"),
    ("sunshine_duration_s", "daylight_duration_s"),
    ("distinct_places", "new_places_visited"),
])

# Columns deliberately left out, with the reason (shown on the methodology page and returned with each run).
EXCLUDED: dict[str, str] = {
    "time_in_daylight_min": "holds only 0 or 1: a unit or aggregation bug to fix first",
    "atl": "tied to ctl and tsb by definition (tsb = ctl - atl)",
    "light_sleep_hours": "a part of total sleep, already covered",
    "awake_hours": "a part of the sleep session, already covered",
    "restorative_sleep_pct": "a ratio of sleep stages, already covered",
    "spend_gbp": "not comparable across countries; spend_normalised covers spend",
    "spend_local": "not comparable across countries; spend_normalised covers spend",
    "journal_written": "binary",
    "was_in_transit": "binary; used as a filter instead",
}


def is_structural(x: str, y: str, lag: int) -> bool:
    if lag == 0:
        return frozenset((x, y)) in STRUCTURAL_PAIRS
    return x == y
