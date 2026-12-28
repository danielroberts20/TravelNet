"""
ml/location/settling/data.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Reads for the settling model and its one table, ml_settling_curves.

A move is an arrival in another country, or the start of a settled stretch at a new base. Arrivals less than STOPOVER_DAYS
apart are one move: a country left that soon was a stopover, and the move is measured from before it (owner's go,
2026-12-28). A new base that close to an arrival is part of the arrival.

Health from before the first location is read too, worked out as the daily summary would but stored nowhere, so it counts
as time before a move and nothing else treats those days as part of the trip.
"""
from __future__ import annotations

from collections import Counter
from datetime import date, timedelta

import pandas as pd

from database.ml import settling
from ml.core.spec import Gate
from ml.features import phase
from ml.features.common import BASE_RADIUS_M, Days, dist, epoch, shift
from ml.location.settling import model
from scheduled_tasks.daily_summary.health import body_and_sleep

NAME = "loc_settling"
STOPOVER_DAYS = 7
OFFSET_DAYS = 7
MIN_COVERAGE_PCT = 50


def _days_apart(a: str, b: str) -> int:
    return (date.fromisoformat(b) - date.fromisoformat(a)).days


def _arrivals(rows: list[dict]) -> list[dict]:
    """Country arrivals with stopovers folded in: {date, left (the day the old country was last seen)}."""
    changes, country, last = [], None, None
    for r in rows:
        code = r["country_code"]
        if not code:
            continue
        if country and code != country:
            changes.append({"date": r["date"], "left": last, "from": country, "to": code})
        country, last = code, r["date"]
    out, start = [], None
    for i, change in enumerate(changes):
        start = start or change
        if i + 1 < len(changes) and _days_apart(change["date"], changes[i + 1]["date"]) < STOPOVER_DAYS:
            continue
        if change["to"] != start["from"]:
            out.append({"date": change["date"], "left": start["left"]})
        start = None
    return out


def _new_bases(rows: list[dict]) -> list[dict]:
    """The first day of each settled stretch at a base other than the settled stretch before it, or after travelling
    when there was none before."""
    out, base, travelled, last = [], None, False, None
    for r in rows:
        if r["phase"] == "settled" and r["base_lat"] is not None:
            here = {"latitude": r["base_lat"], "longitude": r["base_lon"]}
            if travelled and (base is None or dist(base, here) > BASE_RADIUS_M):
                out.append({"date": r["date"], "left": last})
            base, travelled, last = here, False, r["date"]
        else:
            travelled = True
    return out


def find_moves(rows: list[dict]) -> list[dict]:
    """rows: day facts in date order (date, country_code, phase, base_lat, base_lon)."""
    moves = _arrivals(rows)
    for base in _new_bases(rows):
        if all(abs(_days_apart(m["date"], base["date"])) >= STOPOVER_DAYS for m in moves):
            moves.append(base)
    return sorted(moves, key=lambda m: m["date"])


def _hours(offset: str | None) -> float | None:
    """'+10:30' -> 10.5"""
    if not offset:
        return None
    sign = -1 if offset.startswith("-") else 1
    h, m = offset.lstrip("+-").split(":")[:2]
    return sign * (int(h) + int(m) / 60)


def _usual_offset(offsets: dict, first: str, step: int) -> float | None:
    """The commonest offset over OFFSET_DAYS days from `first`, going forward (step 1) or back (-1): a date line
    crossing or a flight day then does not decide it."""
    d = date.fromisoformat(first)
    seen = [offsets.get((d + timedelta(days=step * i)).isoformat()) for i in range(OFFSET_DAYS)]
    seen = [v for v in seen if v is not None]
    return Counter(seen).most_common(1)[0][0] if seen else None


def before_trip(conn, trip_start: str) -> list[str]:
    """The days before the first location that health covers in full, up to WINDOW_DAYS of them."""
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'health_quantity'").fetchone():
        return []
    days = Days(conn)
    floor = days.ctx(shift(trip_start, -model.WINDOW_DAYS))["utc_start"]
    first = conn.execute("SELECT MIN(timestamp) FROM health_quantity WHERE timestamp >= ?", (floor,)).fetchone()[0]
    if first is None:
        return []
    day = days.date_of(epoch(first))
    if days.start(day) < epoch(first):          # a part day
        day = shift(day, 1)
    out = []
    while day < trip_start:
        out.append(day)
        day = shift(day, 1)
    return out


def moves_frame(rows: list[dict], offsets: dict, start: str | None = None) -> pd.DataFrame:
    """static_moves (see model.py) from the day rows and each day's UTC offset in hours. `start` is the first day with
    any data, when that is before the first day row."""
    moves, out = find_moves(rows), []
    for i, m in enumerate(moves):
        end = date.fromisoformat(rows[-1]["date"]) + timedelta(days=1)
        if i + 1 < len(moves):                 # the next move starts when its old place is left
            end = min(end, date.fromisoformat(moves[i + 1]["left"]) + timedelta(days=1))
        after = min((end - date.fromisoformat(m["date"])).days, model.WINDOW_DAYS)
        old, new = _usual_offset(offsets, m["left"], -1), _usual_offset(offsets, m["date"], 1)
        shift = 0.0 if old is None or new is None else (new - old + 12) % 24 - 12
        out.append({"date": m["date"], "before": _days_apart(start or rows[0]["date"], m["left"]) + 1, "after": max(after, 0),
                    "shift_hours": float(shift)})
    frame = pd.DataFrame(out, columns=list(model.MOVE_COLUMNS))
    return frame.astype({"date": str, "before": int, "after": int, "shift_hours": float})


def _moves(conn, today: str | None = None) -> pd.DataFrame:
    rows = [r for r in phase.day_rows(conn) if today is None or r["date"] < today]
    offsets = {r[0]: _hours(r[1]) for r in conn.execute("SELECT date, utc_offset FROM daily_summary")}
    earlier = before_trip(conn, rows[0]["date"]) if rows else []
    return moves_frame(rows, offsets, earlier[0] if earlier else None)


def _day_row(day: str, **values) -> dict:
    return {**{c: None for c in model.DAY_COLUMNS}, "date": day, "transit": 0, **values}


def _earlier_rows(conn) -> list[dict]:
    first = conn.execute("SELECT MIN(date) FROM ml_day_facts").fetchone()[0]
    if first is None:
        return []
    days, out = Days(conn), []
    for day in before_trip(conn, first):
        h = body_and_sleep(conn, days.ctx(day))
        out.append(_day_row(day, sleep_midpoint=h["sleep_midpoint_hr"], sleep_hours=h["sleep_hours"],
                            resting_hr=h["resting_hr"], hrv=h["avg_hrv_ms"], steps=h["steps"] or None))
    return out


def build(conn, as_of) -> dict:
    today = Days(conn).date_of(as_of.timestamp())
    daily = {r[0]: tuple(r[1:]) for r in conn.execute(
        "SELECT date, sleep_midpoint_hr, sleep_hours, resting_hr, avg_hrv_ms, steps, spend_normalised, spend_complete, "
        "transaction_count FROM daily_summary")}
    out = _earlier_rows(conn)
    for r in conn.execute("SELECT date, was_in_transit, hours_known, hours_other, coverage_pct FROM ml_day_facts "
                          "WHERE date < ? ORDER BY date", (today,)):
        day, transit, known, other, coverage = tuple(r)
        midpoint, sleep, rhr, hrv, steps, spend, complete, count = daily.get(day, (None,) * 8)
        if complete and spend is None and not count:
            spend = 0.0
        out.append({
            "date": day, "transit": int(transit or 0),
            "sleep_midpoint": midpoint, "sleep_hours": sleep, "resting_hr": rhr, "hrv": hrv,
            "steps": steps or None, "spend": spend if complete else None,
            # hours_known is time at named places away from base
            "hours_away": (known or 0) + (other or 0) if (coverage or 0) >= MIN_COVERAGE_PCT else None,
        })
    days = pd.DataFrame(out, columns=list(model.DAY_COLUMNS))
    days = days.astype({"date": str, "transit": int, **{m: float for m in model.MEASURES}})
    return {"days": days, "static_moves": _moves(conn, today)}


def gate(conn) -> Gate:
    moves = _moves(conn)
    if moves.empty:
        return Gate(False, False, "Waiting for a first move.")
    counted = int(((moves["before"] >= model.MIN_BEFORE) & (moves["after"] >= model.MIN_AFTER)).sum())
    reason = (f"{counted} of the {model.MIN_MOVES} moves needed before a number of days is shown."
              if counted < model.MIN_MOVES else "A number of days shows for each measure whose range is narrow enough.")
    return Gate(bool((moves["after"] >= model.MIN_FIT_DAYS).any()), True, reason)


def actuals(conn, pending) -> dict:
    return {}


def store(conn, run_id, rows) -> None:
    """Replace the curves. ml_settling_curves is all this model writes."""
    conn.execute(f"DELETE FROM {settling.TABLE}")
    conn.executemany(
        f"INSERT INTO {settling.TABLE} ({', '.join(settling.COLUMNS)}) "
        f"VALUES ({', '.join('?' * len(settling.COLUMNS))})",
        [tuple({**r, "run_id": run_id}[c] for c in settling.COLUMNS) for r in rows])
