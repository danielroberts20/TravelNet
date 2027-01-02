"""
ml/location/embeddings/data.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Reads for the day types model, and its writes: ml_day_embeddings (a row a day) and ml_day_groups. Nothing else reads
either table but the model's Dashboard card and the owner's naming cards (names.py).
"""
from __future__ import annotations

import json

import numpy as np
import pandas as pd

from database.transaction.states import moved_money
from ml.core.spec import Gate
from ml.features.common import BASE_RADIUS_M, Days, dist, epoch
from ml.location.embeddings import model, names
from ml.location.novelty.model import NEW

NAME = "loc_embeddings"
FULL_DAYS = 365                      # until then the groups are provisional

# daily_summary column -> measure, read only where the day's health data is complete
HEALTH = {"steps": "steps", "active_energy_kcal": "active_kcal", "flights_climbed": "flights",
          "time_in_daylight_min": "daylight_min", "avg_walking_speed_kmh": "walk_speed", "resting_hr": "resting_hr",
          "avg_hrv_ms": "hrv_ms", "sleep_hours": "sleep_hours", "sleep_midpoint_hr": "sleep_mid",
          "sleep_efficiency_pct": "sleep_efficiency", "deep_sleep_hours": "deep_sleep", "rem_sleep_hours": "rem_sleep"}
SPEND_GROUPS = {"Food & Dining": "food_out", "Groceries": "groceries", "Transportation": "transport",
                "Entertainment": "leisure", "Travel & Leisure": "leisure", "Shopping": "shopping",
                "Personal Care": "shopping", "Gifts & Donations": "shopping"}
NOT_DAY_SPEND = ("Transfers", "Income", "Savings & Investments", "Debt Repayment", "Housing", "Utilities")


def _away(conn, today: str) -> dict[tuple[str, int], float]:
    """(date, local hour) -> 1 away from base, 0 at base. Unknown hours are left out."""
    states: dict[tuple[str, int], list[float]] = {}
    for day, hour, state in conn.execute(
            "SELECT local_date, local_hour, state FROM ml_hour_facts WHERE local_date < ? AND state != 'unknown' "
            "AND local_hour BETWEEN ? AND ?", (today, model.HOURS[0], model.HOURS[-1])):
        states.setdefault((day, hour), []).append(float(state != "base"))      # a repeated hour has two
    return {key: sum(v) / len(v) for key, v in states.items()}


def _money(conn, first: str, today: str) -> dict[str, dict[str, float]]:
    """date -> the day's spending, by the daily summary's rules (cost of living adjusted where it is known)."""
    clock = Days(conn)
    start, end = clock.start(first), clock.start(today)
    out: dict[str, dict[str, float]] = {}
    for ts, amount, category in conn.execute(
            "SELECT timestamp, ABS(COALESCE(amount_normalised, amount_gbp)), category FROM transactions "
            f"WHERE is_internal = 0 AND is_interest = 0 AND {moved_money()} AND amount_gbp < 0"):
        t = epoch(ts)
        if not start <= t < end or category in NOT_DAY_SPEND:
            continue
        day = out.setdefault(clock.date_of(t), {})
        for key in ("spend", SPEND_GROUPS.get(category)):
            if key:
                day[key] = day.get(key, 0.0) + amount
        day["payments"] = day.get("payments", 0) + 1
    return out


def _novelty(conn) -> dict[str, float]:
    return {ts_key[:10]: value for ts_key, value in conn.execute(
        "SELECT ts_key, value FROM ml_predictions WHERE model = 'loc_novelty' AND key = ? "
        "ORDER BY source DESC", (NEW,))}                               # 'simple' first, 'model' overrides


def _days(conn, today: str) -> pd.DataFrame:
    facts = conn.execute(
        "SELECT date, base_lat, base_lon, was_in_transit, hours_base, hours_known, hours_other, places_visited, "
        "first_time_places, max_km_from_base, distance_km, minutes_walking, minutes_driving FROM ml_day_facts "
        "WHERE date < ? ORDER BY date", (today,)).fetchall()
    if not facts:
        return pd.DataFrame(columns=model.COLUMNS).astype({n: float for n in model.NAMES})
    columns = ("date", "spend_complete", "health_complete", "movement_entropy", "workout_tss", "photo_count",
               "journal_entry_count", *HEALTH)
    summary = {r[0]: dict(zip(columns, r)) for r in conn.execute(f"SELECT {', '.join(columns)} FROM daily_summary")}
    away, money, novelty = _away(conn, today), _money(conn, facts[0][0], today), _novelty(conn)
    spend_names = ("spend", "payments", *sorted(set(SPEND_GROUPS.values())))

    out, before = [], None
    for r in facts:
        day, lat, lon, transit, at_base, known, other, places, first, far, km, walking, driving = tuple(r)
        here = None if lat is None else {"latitude": lat, "longitude": lon}
        seen = bool((at_base or 0) + (known or 0) + (other or 0))
        s = summary.get(day, {})
        row = {"date": day, "novelty": novelty.get(day), "movement_entropy": s.get("movement_entropy"),
               "photos": s.get("photo_count"), "journal_entries": s.get("journal_entry_count")}
        row.update({f"away_{h:02d}": away.get((day, h)) for h in model.HOURS})
        if seen:
            row.update(places=places, first_places=first, max_km=far, distance_km=km, walking_min=walking,
                       driving_min=driving, transit=transit,
                       base_changed=None if here is None or before is None
                       else float(dist(before, here) > BASE_RADIUS_M))
        if s.get("health_complete"):
            row.update({measure: s.get(column) for column, measure in HEALTH.items()})
            if s.get("steps") is not None:
                row["workout_load"] = s.get("workout_tss") or 0.0       # no workout is a load of none
        if s.get("spend_complete"):
            row.update({name: money.get(day, {}).get(name, 0.0) for name in spend_names})
        out.append(row)
        before = here or before
    return pd.DataFrame(out).reindex(columns=model.COLUMNS).astype({n: float for n in model.NAMES})


def build(conn, as_of) -> dict:
    """Every finished day, and what the last run said of the days."""
    today = Days(conn).date_of(as_of.timestamp())
    previous = pd.DataFrame(
        [tuple(r) for r in conn.execute(
            "SELECT date, cluster_label, umap_x, umap_y FROM ml_day_embeddings ORDER BY date")],
        columns=model.PREVIOUS_COLUMNS)
    groups = pd.DataFrame([tuple(r) for r in conn.execute("SELECT group_id FROM ml_day_groups ORDER BY group_id")],
                          columns=["group"])
    return {"days": _days(conn, today),
            "static_previous": previous.astype({"group": float, "x": float, "y": float}),
            "static_groups": groups.astype({"group": int})}


def gate(conn) -> Gate:
    days = conn.execute("SELECT COUNT(*) FROM ml_day_facts WHERE hours_base + hours_known + hours_other > 0").fetchone()[0]
    if days < model.MIN_TRAIN_DAYS:
        return Gate(False, False, f"Waiting for {model.MIN_TRAIN_DAYS} days of location: {days} so far.")
    if days < FULL_DAYS:
        return Gate(True, True, f"A prototype: the groups are provisional until {FULL_DAYS} days ({days} so far).")
    return Gate(True, True, "Finds kinds of day and each day's most similar one.")


def actuals(conn, pending) -> dict:
    return {}


def store(conn, run_id, rows) -> None:
    """Rewrite every day's row. Rows from the simple method carry no groups and change nothing."""
    groups = next((r["groups"] for r in rows if "groups" in r), None)
    if groups is None:
        return
    conn.execute("DELETE FROM ml_day_embeddings")
    conn.executemany(
        "INSERT INTO ml_day_embeddings (date, embedding_json, umap_x, umap_y, reconstruction_error, cluster_label, "
        "confidence, similar_json, model_version) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [(r["date"], json.dumps(r["code"]), r["x"], r["y"], r["error"],
          None if r["group"] < 0 else str(r["group"]), r["sure"],
          None if r["similar"] is None else json.dumps({"date": r["similar"], "matches": r["matches"]}),
          f"run-{run_id}") for r in rows if "date" in r])
    conn.execute("UPDATE ml_day_groups SET active = 0, n_days = 0")
    conn.executemany(
        "INSERT INTO ml_day_groups (group_id, n_days, missing_share, stands_out_json, active, run_id) "
        "VALUES (?, ?, ?, ?, 1, ?) ON CONFLICT(group_id) DO UPDATE SET n_days = excluded.n_days, "
        "missing_share = excluded.missing_share, stands_out_json = excluded.stands_out_json, active = 1, "
        "run_id = excluded.run_id, updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')",
        [(g["group"], g["n_days"], g["missing_share"], json.dumps(g["stands_out"]), run_id) for g in groups])
    names.write(conn)
