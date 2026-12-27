"""
ml/location/transport/data.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Reads for the transport model, and its writes to ml_location_segments.

A journey's mode is the owner's answer (source 'label', put there by ml/features/journeys.py), then the model's while it
is live (source 'model'), then the speed rules'. In shadow the guesses are only recorded in ml_predictions.
"""
from __future__ import annotations

import json
from collections import Counter
from datetime import timedelta

import pandas as pd

from config.editable import get_value
from ml.core.spec import LIVE, MODEL_SOURCE, SHADOW, Gate
from ml.features import journeys
from ml.features.common import Days, epoch, iso
from ml.location.transport import model

NAME = "loc_transport"
RECENT_DAYS = 7                    # guesses about journeys this new are recorded, to be scored when answered
WORKOUTS = {"Outdoor Walk": "walk", "Outdoor Run": "run", "Outdoor Cycling": "cycle"}
WORKOUT_SHARE = 0.8                # of a journey that must lie inside a workout to take its type
NOT_AN_ANSWER = ("mixed", "not_a_journey")


def _workouts(conn) -> list[tuple[float, float, str]]:
    marks = ",".join("?" * len(WORKOUTS))
    rows = conn.execute(f"SELECT name, start_ts, end_ts FROM workouts WHERE name IN ({marks}) AND start_ts IS NOT NULL "
                        "AND end_ts IS NOT NULL ORDER BY start_ts", tuple(WORKOUTS)).fetchall()
    return [(epoch(r[1]), epoch(r[2]), WORKOUTS[r[0]]) for r in rows]


def _workout_type(workouts, start: float, end: float) -> str:
    for w_start, w_end, mode in workouts:
        if end > start and min(end, w_end) - max(start, w_start) >= WORKOUT_SHARE * (end - start):
            return mode
    return ""


def build(conn, as_of) -> dict:
    """Every journey that ended before ``as_of``, flights aside."""
    days, workouts = Days(conn), _workouts(conn)
    since = iso((as_of - timedelta(days=RECENT_DAYS)).timestamp())
    rows = []
    for r in conn.execute("SELECT start_ts, end_ts, mode, source, features_json FROM ml_location_segments "
                          "WHERE end_ts < ? ORDER BY start_ts", (iso(as_of.timestamp()),)):
        start_ts, end_ts, mode, source, stored = r[0], r[1], r[2], r[3], r[4]
        found = json.loads(stored or "{}")
        rule = found.get("rule_mode", "unknown")
        if rule == "flight":
            continue
        label = mode if source == "label" else ""
        workout = "" if label else _workout_type(workouts, epoch(start_ts), epoch(end_ts))
        motion, minutes = found.get("motion") or {}, found.get("duration_mins") or 0
        rows.append({
            "date": days.date_of(epoch(start_ts)), "start_ts": start_ts, "end_ts": end_ts, "rule_mode": rule,
            "label": label or workout, "from_workout": int(bool(workout)), "recent": int(start_ts >= since),
            **{name: found.get(name) for name in model.FEATURES},
            "fixes_per_min": found.get("n_fixes", 0) / minutes if minutes else 0.0,
            **{f"motion_{m}": motion.get(m, 0.0) for m in model.MOTIONS},
        })
    return {"journeys": pd.DataFrame(rows, columns=model.COLUMNS)}


def answered(conn) -> Counter:
    """The owner's live answers that name a way of travelling."""
    return Counter(r[0] for r in conn.execute(
        "SELECT value FROM ml_labels WHERE kind = ? AND superseded_by IS NULL", (journeys.KIND,))
        if r[0] not in NOT_AN_ANSWER)


def gate(conn) -> Gate:
    if not conn.execute("SELECT 1 FROM ml_location_segments LIMIT 1").fetchone():
        return Gate(False, False, "Waiting for journeys.")
    given = sum(answered(conn).values())
    as_of = pd.Timestamp.now(tz="UTC").to_pydatetime()
    examples = [label for label in build(conn, as_of)["journeys"]["label"] if label in model.MODES]
    classes = model.learned_classes(examples)
    taught = Counter(model.target(label, classes) for label in examples)
    enough = sum(taught[c] >= model.CLASS_MIN for c in classes)
    if given >= model.LABELS_MIN and enough >= 2:
        return Gate(True, True, "Learns how you travelled from your answers and workouts.")
    return Gate(False, True, f"Guessing from speed until there are {model.LABELS_MIN} answered journeys and two types "
                             f"with {model.CLASS_MIN} examples: {given} answered, {enough} such types so far.")


def _classes(conn) -> list[str]:
    row = conn.execute("SELECT params_json FROM ml_runs WHERE model = ? AND status = 'success' AND params_json "
                       "IS NOT NULL ORDER BY id DESC LIMIT 1", (NAME,)).fetchone()
    return json.loads(row[0]).get("classes", []) if row else []


def actuals(conn, pending) -> dict:
    """The owner's answer for each recorded guess that now has one, folded as the model folds rare vehicles."""
    classes = _classes(conn)
    labels = conn.execute("SELECT start_ts, end_ts, value FROM ml_labels WHERE kind = ? AND superseded_by IS NULL "
                          "ORDER BY id", (journeys.KIND,)).fetchall()
    out = {}
    for row in pending:
        matches = [value for start, end, value in labels
                   if journeys.same_journey(row["ts_key"], row["key"], start, end)]
        if matches and matches[-1] in model.MODES:
            out[row["id"]] = (model.target(matches[-1], classes) or matches[-1], None)
    return out


def store(conn, run_id, rows) -> None:
    """Put the model's guesses on the journeys while it is live; otherwise leave, or give back, the speed rules'."""
    conn.execute("UPDATE ml_location_segments SET mode = coalesce(json_extract(features_json, '$.rule_mode'), "
                 "'unknown'), confidence = NULL, source = 'rule', model_version = ? WHERE source = 'model'",
                 (journeys.RULE_VERSION,))
    if run_id is None or get_value("LOC_TRANSPORT_MODE", SHADOW) != LIVE:
        return
    conn.executemany(
        "UPDATE ml_location_segments SET mode = ?, confidence = ?, source = 'model', model_version = ? "
        "WHERE start_ts = ? AND end_ts = ? AND source != 'label'",
        [(r["mode"], r["confidence"], f"run-{run_id}", r["start_ts"], r["end_ts"])
         for r in rows if r["source"] == MODEL_SOURCE])
