"""
public/explorer.py
~~~~~~~~~~~~~~~~~~
The data file behind the public website's Explorer (plan: docs plans/PUBLIC_EXPLORER.md).

build_public_explorer() turns the database into coarse aggregates that are safe to publish:
  - whole weeks only (Monday to Sunday, the trip's local dates), at least PUBLIC_EXPLORER_LAG_DAYS after they end;
  - a domain's weekly values only when the week has at least PUBLIC_EXPLORER_MIN_DAYS complete days of it;
  - countries as ISO codes, never a region, city, place or coordinate;
  - health: steps, distance, active energy and sleep hours only;
  - spending as an index (the average published day = 100) and shares of categorised spending, never an amount;
  - correlation coefficients only between public features.

validate_public_explorer() is the backstop: an allow-list of every key and a check of every value. The flow
refuses to write or push a file that fails it.
"""
from __future__ import annotations

import json
import math
import re
import sqlite3
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from typing import Any, Optional

from database.transaction.states import moved_money

SCHEMA_VERSION = 1
LAG_DAYS = 7            # a week is published only this many days after its Sunday
MIN_DAYS = 4            # complete days of a domain a week needs before that domain's values are shown
MIN_COUNTRY_SPEND_DAYS = 14
MAX_BYTES = 200_000

# Columns read from daily_summary. Nothing else is selected, so a new column cannot leak by accident.
_DAY_COLUMNS = (
    "date", "utc_start", "utc_end", "country_code", "was_in_transit",
    "health_complete", "steps", "distance_km", "active_energy_kcal", "sleep_hours",
    "location_complete", "distinct_places", "new_places_visited", "movement_entropy",
    "spend_complete", "spend_gbp",
    "weather_complete", "temp_avg_c", "precipitation_mm",
)

# Correlation features that are public under the plan (activity, sleep hours, movement, the spend index, weather).
PUBLIC_CORR_FEATURES = frozenset({
    "steps", "distance_km", "active_energy_kcal", "flights_climbed", "sleep_hours",
    "movement_entropy", "distinct_places", "new_places_visited", "spend_normalised",
    "temp_avg_c", "precipitation_mm", "uv_index_max", "sunshine_duration_s", "relative_humidity_avg_pct",
})

# Transaction categories folded into a short public list. Categories in SHARE_EXCLUDED are not spending by category
# (money moved, cash taken out) or not categorised yet, so they are left out of the shares; categorised_pct says how
# much of the spending the shares cover. Anything else not named here (friends and family, gifts, healthcare,
# miscellaneous, ...) counts as "Other".
CATEGORY_FOLD = {
    "Food & Dining": "Eating out",
    "Groceries": "Groceries",
    "Housing": "Housing",
    "Utilities": "Housing",
    "Transportation": "Transport",
    "Travel & Leisure": "Travel and leisure",
    "Entertainment": "Travel and leisure",
    "Shopping": "Shopping",
    "Personal Care": "Shopping",
}
PUBLIC_CATEGORIES = frozenset(set(CATEGORY_FOLD.values()) | {"Other"})
SHARE_EXCLUDED = frozenset({"", "Transfers", "Cash Withdrawal", "Income"})

_ROUND = {  # field -> step
    "steps": 100, "distance_km": 0.1, "active_energy_kcal": 10, "sleep_hours": 0.1,
    "cells_a_day": 1, "movement_entropy": 0.01, "temp_avg_c": 0.1, "precipitation_mm": 0.1,
}


def _round(value: Optional[float], step: float) -> Optional[float]:
    if value is None:
        return None
    r = round(value / step) * step
    return int(r) if step >= 1 else round(r, 2)


def _mean(values: list) -> Optional[float]:
    vals = [v for v in values if v is not None]
    return sum(vals) / len(vals) if vals else None


def _monday(d: date) -> date:
    return d - timedelta(days=d.weekday())


def last_publishable_week(today: date) -> date:
    """The Monday of the newest week whose Sunday is at least LAG_DAYS before `today`."""
    sunday = today - timedelta(days=LAG_DAYS)
    sunday -= timedelta(days=(sunday.weekday() + 1) % 7)   # back to a Sunday (weekday 6)
    return sunday - timedelta(days=6)


def load_days(conn: sqlite3.Connection) -> list[dict]:
    cur = conn.execute(f"SELECT {', '.join(_DAY_COLUMNS)} FROM daily_summary ORDER BY date")
    rows = [dict(zip(_DAY_COLUMNS, row)) for row in cur.fetchall()]
    for r in rows:   # stored lower case ("au"); published as ISO 3166 alpha-2 ("AU")
        r["country_code"] = r["country_code"].strip().upper() if isinstance(r["country_code"], str) and r["country_code"].strip() else None
    return rows


def _week_record(monday: date, days: list[dict]) -> dict:
    health = [d for d in days if d["health_complete"]]
    location = [d for d in days if d["location_complete"]]
    weather = [d for d in days if d["weather_complete"]]
    spend = [d for d in days if d["spend_complete"]]
    sleep_days = [d for d in health if d["sleep_hours"] is not None]
    countries = Counter(d["country_code"] for d in days if d["country_code"])

    def h(field):
        return _round(_mean([d[field] for d in health]), _ROUND[field]) if len(health) >= MIN_DAYS else None

    def loc(field):
        return _round(_mean([d[field] for d in location]), _ROUND[field]) if len(location) >= MIN_DAYS else None

    def w(field):
        return _round(_mean([d[field] for d in weather]), _ROUND[field]) if len(weather) >= MIN_DAYS else None

    return {
        "week_start": monday.isoformat(),
        "country_code": countries.most_common(1)[0][0] if countries else None,
        "days": len(days),
        "health_days": len(health),
        "location_days": len(location),
        "spend_days": len(spend),
        "weather_days": len(weather),
        "steps": h("steps"),
        "distance_km": h("distance_km"),
        "active_energy_kcal": h("active_energy_kcal"),
        "sleep_hours": (_round(_mean([d["sleep_hours"] for d in sleep_days]), 0.1)
                        if len(sleep_days) >= MIN_DAYS else None),
        # distinct_places counts distinct ~111 m grid cells a day (location_unified.place_id), not named places.
        "cells_a_day": (_round(_mean([d["distinct_places"] for d in location]), _ROUND["cells_a_day"])
                        if len(location) >= MIN_DAYS else None),
        "new_places": (sum(d["new_places_visited"] or 0 for d in location) if len(location) >= MIN_DAYS else None),
        "travel_days": (sum(1 for d in location if d["was_in_transit"]) if len(location) >= MIN_DAYS else None),
        "movement_entropy": loc("movement_entropy"),
        "spend_index": None,      # filled once the trip's average is known
        "temp_avg_c": w("temp_avg_c"),
        "precipitation_mm": w("precipitation_mm"),
    }


def _published_weeks(days: list[dict], today: date) -> tuple[list[dict], dict[date, list[dict]]]:
    last = last_publishable_week(today)
    by_week: dict[date, list[dict]] = defaultdict(list)
    for d in days:
        monday = _monday(date.fromisoformat(d["date"]))
        if monday <= last:
            by_week[monday].append(d)
    return [_week_record(m, by_week[m]) for m in sorted(by_week)], by_week


def _apply_spend_index(weeks: list[dict], by_week: dict[date, list[dict]]) -> tuple[float | None, list[dict]]:
    """Index each week's mean daily spend against the mean over every spend-complete published day (= 100)."""
    spend_days = [d for m in by_week for d in by_week[m] if d["spend_complete"] and d["spend_gbp"] is not None]
    base = _mean([d["spend_gbp"] for d in spend_days])
    if not base:
        return None, spend_days
    for wk in weeks:
        rows = [d for d in by_week[date.fromisoformat(wk["week_start"])] if d["spend_complete"] and d["spend_gbp"] is not None]
        if len(rows) >= MIN_DAYS:
            wk["spend_index"] = int(round(100 * _mean([d["spend_gbp"] for d in rows]) / base))
    return base, spend_days


def _countries(by_week: dict[date, list[dict]], base: float | None) -> list[dict]:
    days_by: Counter = Counter()
    spend_by: dict[str, list[float]] = defaultdict(list)
    for rows in by_week.values():
        for d in rows:
            if not d["country_code"]:
                continue
            days_by[d["country_code"]] += 1
            if d["spend_complete"] and d["spend_gbp"] is not None:
                spend_by[d["country_code"]].append(d["spend_gbp"])
    out = []
    for code, n in days_by.most_common():
        spend = spend_by.get(code, [])
        index = int(round(100 * _mean(spend) / base)) if base and len(spend) >= MIN_COUNTRY_SPEND_DAYS else None
        out.append({"country_code": code, "days": n, "spend_index": index})
    return out


def _categories(conn: sqlite3.Connection, spend_days: list[dict]) -> tuple[list[dict], Optional[int]]:
    """Shares of categorised spending by folded category over the published spend-complete days (whole percent),
    and the share of all spending those categories cover. Transfers, cash withdrawals, income and uncategorised
    spending are left out of the shares."""
    totals: Counter = Counter()
    everything = 0.0
    for d in spend_days:
        rows = conn.execute(
            "SELECT category, SUM(ABS(amount_gbp)) FROM transactions "
            "WHERE amount_gbp < 0 AND COALESCE(is_internal, 0) = 0 AND COALESCE(is_interest, 0) = 0 "
            f"AND {moved_money()} AND timestamp >= ? AND timestamp < ? GROUP BY category",
            (d["utc_start"], d["utc_end"]),
        ).fetchall()
        for category, total in rows:
            everything += total or 0
            if (category or "") in SHARE_EXCLUDED:
                continue
            totals[CATEGORY_FOLD.get(category, "Other")] += total or 0
    grand = sum(totals.values())
    if not grand:
        return [], None
    shares = [{"category": c, "share_pct": int(round(100 * v / grand))} for c, v in totals.most_common()]
    return shares, int(round(100 * grand / everything))


def _correlations(conn: sqlite3.Connection) -> list[dict]:
    """Same-day, day-to-day correlations between public features, from the latest successful run."""
    try:
        run = conn.execute(
            "SELECT id FROM ml_runs WHERE model = 'feature_correlations' AND status = 'success' ORDER BY id DESC LIMIT 1"
        ).fetchone()
        if not run:
            return []
        rows = conn.execute(
            "SELECT feature_x, feature_y, spearman_rho, n_eff, robust FROM ml_feature_correlations "
            "WHERE run_id = ? AND view = 'day_to_day' AND lag = 0 AND spearman_rho IS NOT NULL",
            (run[0],),
        ).fetchall()
    except sqlite3.OperationalError:
        return []
    return [
        {"a": a, "b": b, "rho": round(rho, 2), "n_eff": int(n_eff or 0), "robust": bool(robust)}
        for a, b, rho, n_eff, robust in rows
        if a in PUBLIC_CORR_FEATURES and b in PUBLIC_CORR_FEATURES and a != b
    ]


def _legs(travel: dict, through_week: Optional[date]) -> list[dict]:
    from public.stats import _leg_arrival, _leg_departure   # the itinerary helpers the stats route uses

    out = []
    for leg in (travel or {}).get("legs", []) or []:
        arrival, departure = _leg_arrival(leg), _leg_departure(leg)
        first = _monday(arrival) if arrival else None
        last = _monday(departure) if departure else through_week
        if first is None or through_week is None or first > through_week:
            first = last = None
        elif last and last > through_week:
            last = through_week
        out.append({
            "id": str(leg.get("id", "")), "name": str(leg.get("name", "")), "emoji": str(leg.get("emoji", "")),
            "stopover": bool(leg.get("stopover", False)),
            "first_week": first.isoformat() if first else None,
            "last_week": last.isoformat() if last else None,
        })
    return out


def build_public_explorer(conn: sqlite3.Connection, today: date, travel: dict, now: datetime | None = None) -> dict:
    days = load_days(conn)
    weeks, by_week = _published_weeks(days, today)
    base, spend_days = _apply_spend_index(weeks, by_week)
    categories, categorised_pct = _categories(conn, spend_days)
    through = date.fromisoformat(weeks[-1]["week_start"]) if weeks else None
    return {
        "schema": SCHEMA_VERSION,
        "generated_at": (now or datetime.now(timezone.utc)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "through_week": through.isoformat() if through else None,
        "weeks": weeks,
        "countries": _countries(by_week, base),
        "categories": categories,
        "categorised_pct": categorised_pct,
        "correlations": _correlations(conn),
        "legs": _legs(travel, through),
    }


# ---------------------------------------------------------------------------
# Validator: the allow-list. Anything not described here fails.
# ---------------------------------------------------------------------------

_TOP = {"schema", "generated_at", "through_week", "weeks", "countries", "categories", "categorised_pct",
        "correlations", "legs"}
_WEEK_NUMBERS = {"steps", "distance_km", "active_energy_kcal", "sleep_hours", "cells_a_day", "new_places",
                 "travel_days", "movement_entropy", "spend_index", "temp_avg_c", "precipitation_mm"}
_WEEK_COUNTS = {"days", "health_days", "location_days", "spend_days", "weather_days"}
_WEEK_KEYS = {"week_start", "country_code"} | _WEEK_NUMBERS | _WEEK_COUNTS
_DOMAIN_OF = {"steps": "health_days", "distance_km": "health_days", "active_energy_kcal": "health_days",
              "sleep_hours": "health_days", "cells_a_day": "location_days", "new_places": "location_days",
              "travel_days": "location_days", "movement_entropy": "location_days", "spend_index": "spend_days",
              "temp_avg_c": "weather_days", "precipitation_mm": "weather_days"}
_COUNTRY = re.compile(r"^[A-Z]{2}$")
_ISO_DAY = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_ISO_UTC = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")
_LEG_TEXT = re.compile(r"^[\w &().'/-]{0,40}$")


def _num(v) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def validate_public_explorer(doc: Any, today: date) -> list[str]:
    """Return every problem with `doc`; an empty list means it may be published."""
    p: list[str] = []
    if not isinstance(doc, dict):
        return ["not an object"]
    extra = set(doc) - _TOP
    if extra:
        p.append(f"unknown top-level keys: {sorted(extra)}")
    if doc.get("schema") != SCHEMA_VERSION:
        p.append("wrong schema version")
    if not isinstance(doc.get("generated_at"), str) or not _ISO_UTC.match(doc["generated_at"]):
        p.append("generated_at is not an ISO UTC time")
    last_ok = last_publishable_week(today)

    for i, wk in enumerate(doc.get("weeks") or []):
        if not isinstance(wk, dict) or set(wk) != _WEEK_KEYS:
            p.append(f"weeks[{i}]: keys do not match the allow-list")
            continue
        ws = wk["week_start"]
        if not isinstance(ws, str) or not _ISO_DAY.match(ws):
            p.append(f"weeks[{i}]: bad week_start"); continue
        monday = date.fromisoformat(ws)
        if monday.weekday() != 0:
            p.append(f"weeks[{i}]: week_start is not a Monday")
        if monday > last_ok:
            p.append(f"weeks[{i}]: week {ws} is too recent to publish")
        if wk["country_code"] is not None and not (isinstance(wk["country_code"], str) and _COUNTRY.match(wk["country_code"])):
            p.append(f"weeks[{i}]: country_code is not an ISO code")
        for k in _WEEK_COUNTS:
            if not (isinstance(wk[k], int) and 0 <= wk[k] <= 7):
                p.append(f"weeks[{i}]: {k} out of range")
        for k in _WEEK_NUMBERS:
            v = wk[k]
            if v is None:
                continue
            if not _num(v):
                p.append(f"weeks[{i}]: {k} is not a number"); continue
            n = wk[_DOMAIN_OF[k]]
            if not (isinstance(n, int) and n >= MIN_DAYS):
                p.append(f"weeks[{i}]: {k} shown with only {n} complete days")
        if _num(wk.get("spend_index")) and not isinstance(wk["spend_index"], int):
            p.append(f"weeks[{i}]: spend_index must be a whole number")

    for i, c in enumerate(doc.get("countries") or []):
        if not isinstance(c, dict) or set(c) != {"country_code", "days", "spend_index"}:
            p.append(f"countries[{i}]: keys do not match the allow-list"); continue
        if not (isinstance(c["country_code"], str) and _COUNTRY.match(c["country_code"])):
            p.append(f"countries[{i}]: not an ISO code")
        if not (isinstance(c["days"], int) and c["days"] >= 0):
            p.append(f"countries[{i}]: bad days")
        if c["spend_index"] is not None and not isinstance(c["spend_index"], int):
            p.append(f"countries[{i}]: spend_index must be a whole number")

    cp = doc.get("categorised_pct")
    if cp is not None and not (isinstance(cp, int) and not isinstance(cp, bool) and 0 <= cp <= 100):
        p.append("categorised_pct out of range")
    for i, c in enumerate(doc.get("categories") or []):
        if not isinstance(c, dict) or set(c) != {"category", "share_pct"}:
            p.append(f"categories[{i}]: keys do not match the allow-list"); continue
        if c["category"] not in PUBLIC_CATEGORIES:
            p.append(f"categories[{i}]: category not on the public list")
        if not (isinstance(c["share_pct"], int) and 0 <= c["share_pct"] <= 100):
            p.append(f"categories[{i}]: share out of range")

    for i, c in enumerate(doc.get("correlations") or []):
        if not isinstance(c, dict) or set(c) != {"a", "b", "rho", "n_eff", "robust"}:
            p.append(f"correlations[{i}]: keys do not match the allow-list"); continue
        if c["a"] not in PUBLIC_CORR_FEATURES or c["b"] not in PUBLIC_CORR_FEATURES:
            p.append(f"correlations[{i}]: feature is not public")
        if not (_num(c["rho"]) and -1 <= c["rho"] <= 1):
            p.append(f"correlations[{i}]: rho out of range")

    for i, leg in enumerate(doc.get("legs") or []):
        if not isinstance(leg, dict) or set(leg) != {"id", "name", "emoji", "stopover", "first_week", "last_week"}:
            p.append(f"legs[{i}]: keys do not match the allow-list"); continue
        for k in ("id", "name"):
            if not (isinstance(leg[k], str) and _LEG_TEXT.match(leg[k])):
                p.append(f"legs[{i}]: {k} has unexpected text")
        if not (isinstance(leg["emoji"], str) and len(leg["emoji"]) <= 8) or not isinstance(leg["stopover"], bool):
            p.append(f"legs[{i}]: emoji or stopover has an unexpected value")
        for k in ("first_week", "last_week"):
            v = leg[k]
            if v is not None and (not isinstance(v, str) or not _ISO_DAY.match(v) or date.fromisoformat(v) > last_ok):
                p.append(f"legs[{i}]: {k} is not a published week")

    size = len(json.dumps(doc, ensure_ascii=False).encode())
    if size > MAX_BYTES:
        p.append(f"file is {size} bytes, over the {MAX_BYTES} cap")
    return p
