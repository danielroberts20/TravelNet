"""
ml/location/routine/data.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~
Reads for the routine model, and the outcomes and surprise filled in afterwards. It has no table of its own.

An hour's outcome is 1 for away (at another place) and 0 for base; its surprise is minus the log of the chance given to
what happened. A day's row (key `day`) takes as its outcome the mean surprise of the served hours, and as its surprise
the share of the last RANK_DAYS days of the same phase that were less surprising.
"""
from __future__ import annotations

import math

import pandas as pd

from ml.core import evaluate, store as runs
from ml.core.spec import MODEL_SOURCE, SIMPLE_SOURCE, Gate
from ml.features import phase
from ml.features.common import Days
from ml.location.routine import model

NAME = "loc_routine"
DAY_KEY = "day"
AWAY = {"base": 0, "known": 1, "other": 1}
MIN_SHOW_DAYS = model.SIMPLE_DAYS
MIN_TRAIN = model.MIN_TRAIN_DAYS + model.TEST_DAYS
RANK_DAYS = 90
MIN_RANKED = 30                 # earlier days of the same phase before a day is ranked at all
MIN_HOURS = 12                  # known waking hours before a day gets a surprise score


def gate(conn) -> Gate:
    n = conn.execute("SELECT COUNT(*) FROM ml_day_facts").fetchone()[0]
    if n < MIN_SHOW_DAYS:
        return Gate(False, False, f"Waiting for {MIN_SHOW_DAYS} days of location history; there are {n}.")
    if n < MIN_TRAIN:
        return Gate(False, True, f"Using the simple rule until there are {MIN_TRAIN} days to train on; there are {n}.")
    return Gate(True, True, "Predicts each waking hour from earlier days only.")


def day_phases(conn, before: str | None = None) -> list[dict]:
    """Every day's facts in date order, with the phase as it could be known that night."""
    rows = [dict(r) for r in conn.execute(
        "SELECT date, base_lat, base_lon, was_in_transit, nights_at_base FROM ml_day_facts "
        "WHERE ? IS NULL OR date < ? ORDER BY date", (before, before))]
    for row, found in zip(rows, phase.phase_as_of(rows)):
        row["phase"] = found
    return rows


def build(conn, as_of) -> dict:
    today = Days(conn).date_of(as_of.timestamp())
    hours = [(day, hour, AWAY.get(state)) for day, hour, state in conn.execute(
        "SELECT local_date, local_hour, state FROM ml_hour_facts WHERE local_date < ? AND local_hour BETWEEN ? AND ? "
        "ORDER BY hour_utc", (today, model.WAKING[0], model.WAKING[-1]))]
    days = [(r["date"], r["nights_at_base"], r["phase"]) for r in day_phases(conn, today)]
    return {"hours": pd.DataFrame(hours, columns=["date", "hour", "away"]).astype({"away": float}),
            "days": pd.DataFrame(days, columns=["date", "nights_at_base", "phase"]),
            "today": pd.DataFrame({"date": [today]})}


def store(conn, run_id, rows) -> None:
    """Nothing of its own: the predictions are the record."""


def known_hours(conn, day: str) -> dict[int, int]:
    """{waking hour: away} for the hours of a finished day that are known. The feature layer only builds finished days."""
    out: dict[int, int] = {}
    for hour, state in conn.execute(
            "SELECT local_hour, state FROM ml_hour_facts WHERE local_date = ? AND local_hour BETWEEN ? AND ?",
            (day, model.WAKING[0], model.WAKING[-1])):
        if state in AWAY:
            out[hour] = max(out.get(hour, 0), AWAY[state])
    return out


def surprise_of(chance: float, away: int) -> float:
    p = min(max(chance, 1e-6), 1 - 1e-6)
    return -math.log(p if away else 1 - p)


def served_hours(conn, day: str, use_simple: bool) -> dict[int, float]:
    """{hour: chance} that was served for a day: the model's where it predicted and is trusted, else the simple rule's."""
    found = {SIMPLE_SOURCE: {}, MODEL_SOURCE: {}}
    for ts_key, value, source in conn.execute(
            "SELECT ts_key, value, source FROM ml_predictions WHERE model = ? AND key = '' AND ts_key >= ? "
            "AND ts_key < ?", (NAME, f"{day}T", f"{day}U")):
        found[source][int(ts_key[11:13])] = value
    return {**found[SIMPLE_SOURCE], **({} if use_simple else found[MODEL_SOURCE])}


def _ready(conn, day: str, outcomes: dict) -> bool:
    """Every waking hour known, or enough of them once two later days have been built and late uploads are unlikely."""
    if len(outcomes) >= len(model.WAKING):
        return True
    later = conn.execute("SELECT COUNT(*) FROM ml_day_facts WHERE date > ?", (day,)).fetchone()[0]
    return len(outcomes) >= MIN_HOURS and later >= 2


def actuals(conn, pending) -> dict:
    found: dict[int, tuple] = {}
    outcomes: dict[str, dict[int, int]] = {}
    day_rows = []
    for row_id, ts_key, key, value, _source in pending:
        day = ts_key[:10]
        if day not in outcomes:
            outcomes[day] = known_hours(conn, day)
        if key == DAY_KEY:
            day_rows.append((day, row_id))
        elif int(ts_key[11:13]) in outcomes[day]:
            away = outcomes[day][int(ts_key[11:13])]
            found[row_id] = (away, surprise_of(value, away))
    if day_rows:
        found.update(_day_scores(conn, sorted(day_rows), outcomes))
    return found


def _day_scores(conn, day_rows, outcomes) -> dict:
    use_simple = evaluate.fallback(runs.scored_pairs(conn, NAME, model.VERSION), model.score, "log_loss", False)[0]
    phases = {r["date"]: r["phase"] for r in day_phases(conn)}
    scored = {ts_key: actual for ts_key, actual in conn.execute(
        "SELECT ts_key, actual FROM ml_predictions WHERE model = ? AND key = ? AND actual IS NOT NULL",
        (NAME, DAY_KEY))}
    out = {}
    for day, row_id in day_rows:
        if not _ready(conn, day, outcomes[day]):
            continue
        chances = served_hours(conn, day, use_simple)
        parts = [surprise_of(chances[h], away) for h, away in outcomes[day].items() if h in chances]
        if len(parts) < MIN_HOURS:
            continue
        mean = sum(parts) / len(parts)
        earlier = [scored[d] for d in sorted(scored, reverse=True) if d < day and phases.get(d) == phases.get(day)]
        earlier = earlier[:RANK_DAYS]
        rank = sum(v < mean for v in earlier) / len(earlier) if len(earlier) >= MIN_RANKED else None
        out[row_id] = (mean, rank)
        scored[day] = mean
    return out
