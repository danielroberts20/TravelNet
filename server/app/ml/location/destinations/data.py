"""
ml/location/destinations/data.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Reads for destination profiles and their one table, ml_destination_profiles, which each run rewrites.

Only days inside a travel period and before today are read, so time at home is never a leg. Bases are the trip phase
rule's settled stretches, with the owner's answers already applied.
"""
from __future__ import annotations

import json

import pandas as pd

from database.transaction.states import moved_money
from ml.core.spec import Gate
from ml.features.common import Days, epoch, iso
from ml.location.destinations import model
from ml.spend_anomalies import NOT_SPENDING

NAME = "loc_destinations"
TABLE = "ml_destination_profiles"
MIN_COVERAGE_PCT = 50

_DAYS = """
    SELECT f.date, f.country_code, f.was_in_transit, f.hours_known, f.hours_other, f.coverage_pct, f.distance_km,
           f.places_visited, f.first_time_places, f.max_km_from_base, f.minutes_walking,
           s.sleep_hours, s.avg_valence, s.steps, s.active_energy_kcal, s.spend_complete
    FROM ml_day_facts f LEFT JOIN daily_summary s ON s.date = f.date
    WHERE f.date < ? AND EXISTS (SELECT 1 FROM periods p WHERE p.kind = 'travel' AND f.date >= p.start_date
                                 AND (p.end_date IS NULL OR f.date <= p.end_date))
    ORDER BY f.date
"""


def _days(conn, today: str) -> pd.DataFrame:
    out = []
    for r in conn.execute(_DAYS, (today,)):
        (day, country, transit, known, other, coverage, distance, places, new, far, walking, sleep, mood, steps,
         kcal, complete) = tuple(r)
        seen = (coverage or 0) >= MIN_COVERAGE_PCT      # an unrecorded day says nothing about where the owner went
        out.append({
            "date": day, "country_code": country, "transit": int(transit or 0), "spend_complete": int(complete or 0),
            "hours_away": (known or 0) + (other or 0) if seen else None,
            "distance_km": distance if seen else None, "places_visited": places if seen else None,
            "new_places": new if seen else None, "max_km_from_base": far if seen else None,
            "minutes_walking": walking if seen else None,
            "sleep_hours": sleep or None, "mood": mood, "steps": steps or None, "active_kcal": kcal or None,
        })
    frame = pd.DataFrame(out, columns=list(model.DAY_COLUMNS))
    return frame.astype({"date": str, "transit": int, "spend_complete": int, **{m: float for m in model.MEASURES}})


def _bases(conn) -> pd.DataFrame:
    out = []
    for r in conn.execute("SELECT detail_json FROM ml_segments WHERE source = 'rule' AND label = 'settled' "
                          "ORDER BY start_ts"):
        d = json.loads(r[0] or "{}")
        if d.get("first") and d.get("last"):
            out.append({"first": d["first"], "last": d["last"], "open": bool(d.get("open"))})
    return pd.DataFrame(out, columns=list(model.BASE_COLUMNS))


def _payments(conn, dates: list[str]) -> pd.DataFrame:
    """Money spent on these days, matched to a day as the daily summary does."""
    out = []
    if dates:
        days = Days(conn)
        start, end = days.bounds(dates[0])[0], days.bounds(dates[-1])[1]
        marks = ", ".join("?" * len(NOT_SPENDING))
        wanted = set(dates)
        for r in conn.execute(
                f"SELECT timestamp, category, sub_category, amount_gbp FROM transactions WHERE timestamp >= ? "
                f"AND timestamp < ? AND is_internal = 0 AND is_interest = 0 AND {moved_money()} "
                f"AND amount_gbp < 0 AND COALESCE(category, '') NOT IN ({marks}) ORDER BY timestamp, id",
                (iso(start), iso(end), *sorted(NOT_SPENDING))):
            timestamp, category, sub, amount = tuple(r)
            day = days.date_of(epoch(timestamp))
            if day in wanted:
                out.append({"date": day, "category": category or "Other", "sub_category": sub or "",
                            "amount_gbp": abs(float(amount))})
    frame = pd.DataFrame(out, columns=list(model.PAYMENT_COLUMNS))
    return frame.astype({"date": str, "category": str, "sub_category": str, "amount_gbp": float})


def build(conn, as_of) -> dict:
    days = _days(conn, Days(conn).date_of(as_of.timestamp()))
    return {"days": days, "static_bases": _bases(conn), "payments": _payments(conn, list(days["date"]))}


def gate(conn) -> Gate:
    today = conn.execute("SELECT date('now', '+1 day')").fetchone()[0]
    days = _days(conn, today)
    ready = sum(len(model.used_dates(leg, days)) >= model.MIN_DAYS for leg in model.find_legs(days, _bases(conn)))
    if not ready:
        return Gate(False, False, "Waiting for a leg with enough days.")
    reason = "Medians of each leg, so there is nothing to train."
    if ready < model.GROUP_LEGS:
        reason += f" Legs are grouped once there are {model.GROUP_LEGS} ({ready} now)."
    return Gate(False, True, reason)


def actuals(conn, pending) -> dict:
    return {}


def store(conn, run_id, rows) -> None:
    """Replace the profiles. Everything in them comes from other tables, so nothing is lost."""
    conn.execute(f"DELETE FROM {TABLE}")
    conn.executemany(
        f"INSERT INTO {TABLE} (country_code, leg_start_date, leg_end_date, features_json, cluster_label, model_version) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        [(r["country_code"], r["leg_start_date"], r["leg_end_date"], r["features_json"], r["cluster_label"],
          str(model.VERSION)) for r in rows])
