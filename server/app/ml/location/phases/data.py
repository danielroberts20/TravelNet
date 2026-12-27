"""
ml/location/phases/data.py
~~~~~~~~~~~~~~~~~~~~~~~~~~
Reads for the trip phase model, and its writes: ml_trip_states, ml_trip_days and, while live, ml_segments rows with
source 'hmm'. It never writes ml_day_facts.phase: the rule keeps that, so baselines have one vocabulary.
"""
from __future__ import annotations

import json
from datetime import date, timedelta
from statistics import median

import numpy as np
import pandas as pd

from config.editable import get_value
from database.ml import trip_states
from ml.core.spec import LIVE, SHADOW, Gate
from ml.features import phase
from ml.features.common import BASE_RADIUS_M, Days, dist, iso
from ml.location.novelty.model import NEW
from ml.location.phases import model

NAME = "loc_phases"
SPEND_DAYS, SPEND_MIN = 28, 7


def _confirmed(conn) -> dict[str, tuple[str, str]]:
    """date -> (phase, first date of its stretch) for the stretches the owner confirmed."""
    out = {}
    for label, detail_json in conn.execute(
            "SELECT label, detail_json FROM ml_segments WHERE source = 'rule' AND confirmed_at IS NOT NULL "
            "AND label IN ('settled', 'moving') ORDER BY start_ts"):
        d = json.loads(detail_json or "{}")
        day, last = date.fromisoformat(d["first"]), date.fromisoformat(d["last"])
        while day <= last:
            out[day.isoformat()] = (label, d["first"])
            day += timedelta(days=1)
    return out


def _spend(values: dict[str, float], day: str) -> float:
    """Log of the day's spend against the usual (median) of the days before it."""
    d = date.fromisoformat(day)
    before = [values[k] for k in ((d - timedelta(days=n)).isoformat() for n in range(1, SPEND_DAYS + 1)) if k in values]
    if day not in values or len(before) < SPEND_MIN:
        return np.nan
    return float(np.log1p(values[day]) - np.log1p(median(before)))


def build(conn, as_of) -> dict:
    """Every finished day, and the states known already."""
    rows = phase.day_rows(conn)
    rule = dict(zip((r["date"] for r in rows), phase.phase_as_of(rows)))
    today = Days(conn).date_of(as_of.timestamp())
    confirmed = _confirmed(conn)
    daily = {r[0]: r for r in conn.execute(
        "SELECT date, spend_gbp, spend_complete, sleep_hours, avg_valence FROM daily_summary")}
    spend = {d: float(r[1] or 0.0) for d, r in daily.items() if r[2]}
    novelty = {}
    for ts_key, value in conn.execute("SELECT ts_key, value FROM ml_predictions WHERE model = 'loc_novelty' AND key = ? "
                                      "ORDER BY source DESC", (NEW,)):      # 'simple' first, 'model' overrides
        novelty[ts_key[:10]] = value
    out, before = [], None
    for r in conn.execute("SELECT date, base_lat, base_lon, was_in_transit, hours_base, hours_known, hours_other, "
                          "places_visited, first_time_places, max_km_from_base FROM ml_day_facts WHERE date < ? ORDER BY date", (today,)):
        day, lat, lon, transit, at_base, known, other, places, first, far = tuple(r)
        here = None if lat is None else {"latitude": lat, "longitude": lon}
        away = (known or 0) + (other or 0)            # at a named place, or anywhere else
        seen = bool((at_base or 0) + away)
        extra = daily.get(day)
        said, stretch = confirmed.get(day, ("", ""))
        out.append({
            "date": day, "transit": int(transit or 0), "rule": rule[day], "confirmed": "" if transit else said,
            "stretch": "" if transit else stretch,
            "hours_away": away if seen else np.nan, "max_km": far if seen else np.nan,
            "base_changed": np.nan if here is None or before is None else float(dist(before, here) > BASE_RADIUS_M),
            "places": places if seen else np.nan, "first_places": first if seen else np.nan,
            "novelty": novelty.get(day, np.nan), "spend": _spend(spend, day),
            "sleep": extra[3] if extra and extra[3] is not None else np.nan,
            "mood": extra[4] if extra and extra[4] is not None else np.nan,
        })
        before = here or before
    known_states = [{"state": s["state_id"], "phase": s["said_phase"] or "",
                     **{f: s["averages"].get(f) for f in model.FEATURES}} for s in trip_states.states(conn)]
    days = pd.DataFrame(out, columns=model.COLUMNS)
    days[list(model.FEATURES)] = days[list(model.FEATURES)].astype(float)
    static = pd.DataFrame(known_states, columns=model.STATE_COLUMNS)
    static = static.astype({"state": int, **{f: float for f in model.FEATURES}})
    return {"days": days, "static_states": static}


def gate(conn) -> Gate:
    days = conn.execute("SELECT COUNT(*) FROM ml_day_facts WHERE hours_base + hours_known + hours_other > 0").fetchone()[0]
    if days < model.MIN_TRAIN_DAYS:
        return Gate(False, False, f"Waiting for {model.MIN_TRAIN_DAYS} days of location: {days} so far.")
    return Gate(True, True, "Finds types of day from the daily measures; the rule still sets every day's phase.")


def actuals(conn, pending) -> dict:
    """The phase of the confirmed stretch each recorded day fell in."""
    confirmed = _confirmed(conn)
    return {row["id"]: (confirmed[row["ts_key"]][0], None) for row in pending if row["ts_key"] in confirmed}


def _dropped_short(rows: list[dict]) -> list[list]:
    """Runs of one state as [state, first date, last date, days]. A run under MIN_STRETCH days is not a stretch: its
    days join the run before it (or after it, at the start)."""
    runs: list[list] = []
    for r in rows:
        if runs and runs[-1][0] == r["full_state"]:
            runs[-1][2], runs[-1][3] = r["ts_key"], runs[-1][3] + 1
        else:
            runs.append([r["full_state"], r["ts_key"], r["ts_key"], 1])
    out: list[list] = []
    early = None
    for run in runs:
        if run[3] < model.MIN_STRETCH:
            if out:
                out[-1][2], out[-1][3] = run[2], out[-1][3] + run[3]
            else:
                early = early or [run[1], 0]
                early[1] += run[3]
            continue
        if early:
            run[1], run[3], early = early[0], run[3] + early[1], None
        if out and out[-1][0] == run[0]:
            out[-1][2], out[-1][3] = run[2], out[-1][3] + run[3]
        else:
            out.append(run)
    return out or runs


def store(conn, run_id, rows) -> None:
    """Keep the states and both readings of each day. Rows from the simple method carry no states and change nothing."""
    found = next((r["states"] for r in rows if "states" in r), None)
    if found is None:
        return
    days = [r for r in rows if "ts_key" in r]
    runs = _dropped_short(days)
    full = {}
    for state, first, last, _ in runs:
        full.update({r["ts_key"]: state for r in days if first <= r["ts_key"] <= last})
    conn.execute("DELETE FROM ml_trip_days")
    conn.executemany("INSERT INTO ml_trip_days (date, past_state, full_state, run_id) VALUES (?, ?, ?, ?)",
                     [(r["ts_key"], r["past_state"], full[r["ts_key"]], run_id) for r in days])
    trip_states.save(conn, found, {s: sum(v == s for v in full.values()) for s in {f["state"] for f in found}}, run_id)

    conn.execute("DELETE FROM ml_segments WHERE source = 'hmm'")
    if get_value("LOC_PHASES_MODE", SHADOW) != LIVE:
        return
    named = {s["state_id"]: s for s in trip_states.states(conn)}
    clock = Days(conn)
    for state, first, last, n in runs:
        s = named[state]
        detail = {"first": first, "last": last, "days": n, "state": state, "name": s["name"] or s["proposed"]}
        conn.execute("INSERT INTO ml_segments (start_ts, end_ts, label, model_version, source, detail_json) "
                     "VALUES (?, ?, ?, ?, 'hmm', ?)",
                     (iso(clock.bounds(first)[0]), iso(clock.bounds(last)[1]), s["phase"], f"run-{run_id}",
                      json.dumps(detail)))
