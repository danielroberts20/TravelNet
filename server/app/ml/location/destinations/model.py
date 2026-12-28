"""
ml/location/destinations/model.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Destination profiles. Pure: nothing is trained and nothing here reads the database.

A leg is, inside one country stretch, either a base (a settled stretch of BASE_DAYS or more) or all the other days
together. Its first SKIP_DAYS days and its transit days are left out, and a leg with under MIN_DAYS days left has no
profile. A profile holds counts, medians and spreads only: no places and no coordinates, because Trevor reads the table.

predict() adds what needs the legs side by side: which are alike, and, from GROUP_LEGS legs, groups of them. simple()
is the profiles alone.
"""
from __future__ import annotations

import json

import numpy as np
import pandas as pd

VERSION = 1
BASE_DAYS = 14
SKIP_DAYS = 3
MIN_DAYS = 3              # days a leg needs for a profile, and values a measure needs for a median
MIN_PAYMENTS = 5          # payments a typical price needs
MIN_SHARED = 4            # measures two legs must both have to be compared
MIN_COMPARE = 7           # days behind a figure before it counts towards how alike two legs are
GROUP_LEGS = 8
MAX_GROUPS = 4

MEDIANS = ("hours_away", "distance_km", "places_visited", "max_km_from_base", "minutes_walking", "sleep_hours",
           "mood", "steps", "active_kcal")
MEANS = ("new_places",)   # most days have none, so a median says nothing
MEASURES = MEDIANS + MEANS
SPEND = "spend"           # spend per day, compared between legs like a measure

DAY_COLUMNS = ("date", "country_code", "transit", "spend_complete", *MEASURES)
BASE_COLUMNS = ("first", "last", "open")
PAYMENT_COLUMNS = ("date", "category", "sub_category", "amount_gbp")

COSTS = {
    "groceries": lambda p: p["category"] == "Groceries",
    "eating_out": lambda p: (p["category"] == "Food & Dining") & (p["sub_category"] != "Bar / Pub"),
    "drinks": lambda p: (p["category"] == "Food & Dining") & (p["sub_category"] == "Bar / Pub"),
    "transport": lambda p: p["category"] == "Transportation",
}


def _round(v) -> float:
    return round(float(v), 2)


def _country_stretches(days: pd.DataFrame) -> list[tuple[str, list[str]]]:
    """(country, dates) of each unbroken run in one country. A day with no country belongs to the run it falls in."""
    out: list[tuple[str, list[str]]] = []
    for date, country in zip(days["date"], days["country_code"]):
        country = country if isinstance(country, str) and country else None
        if out and country in (None, out[-1][0]):
            out[-1][1].append(date)
        elif country:
            out.append((country, [date]))
    return out


def find_legs(days: pd.DataFrame, bases: pd.DataFrame) -> list[dict]:
    """The legs in date order: country_code, kind ('base', 'road', or 'country' when it has no base), dates, open."""
    stretches, out = _country_stretches(days), []
    for n, (country, dates) in enumerate(stretches):
        here, latest = n == len(stretches) - 1, dates[-1]
        rest, found = set(dates), []
        for first, last, open_ in zip(bases["first"], bases["last"], bases["open"]):
            inside = [d for d in dates if first <= d <= last]
            if len(inside) < BASE_DAYS:
                continue
            rest -= set(inside)
            found.append({"country_code": country, "kind": "base", "dates": inside,
                          "open": here and (bool(open_) or inside[-1] == latest)})
        if rest:
            found.append({"country_code": country, "kind": "road" if found else "country", "dates": sorted(rest),
                          "open": here})
        out.extend(sorted(found, key=lambda leg: leg["dates"][0]))
    return out


def used_dates(leg: dict, days: pd.DataFrame) -> list[str]:
    transit = set(days.loc[days["transit"] == 1, "date"])
    return [d for d in leg["dates"][SKIP_DAYS:] if d not in transit]


def _measure(values: pd.Series, mean: bool) -> dict:
    values = values.dropna()
    n = int(len(values))
    if n < MIN_DAYS:
        return {"value": None, "low": None, "high": None, "n": n}
    if mean:
        return {"value": _round(values.mean()), "low": None, "high": None, "n": n}
    low, mid, high = np.percentile(values.to_numpy(dtype=float), (25, 50, 75))
    return {"value": _round(mid), "low": _round(low), "high": _round(high), "n": n}


def _daily_spend(days: pd.DataFrame, payments: pd.DataFrame, dates: list[str]) -> pd.Series:
    """Spend of each of these days whose statements are all in, zero when nothing was bought."""
    complete = days.loc[days["date"].isin(dates) & (days["spend_complete"] == 1), "date"]
    totals = payments.groupby("date")["amount_gbp"].sum()
    return pd.Series([float(totals.get(d, 0.0)) for d in complete], index=list(complete), dtype=float)


def _spend(days: pd.DataFrame, payments: pd.DataFrame, dates: list[str]) -> dict:
    daily = _daily_spend(days, payments, dates)
    n = int(len(daily))
    if n < MIN_DAYS:
        return {"days": n, "per_day": None, "categories": {}}
    mine = payments[payments["date"].isin(daily.index)]
    by_category = mine.groupby("category")["amount_gbp"].sum().sort_values(ascending=False)
    return {"days": n, "per_day": _round(daily.sum() / n),
            "categories": {c: _round(v / n) for c, v in by_category.items()}}


def _typical(payments: pd.DataFrame, pick) -> tuple[float | None, int]:
    found = payments.loc[pick(payments), "amount_gbp"] if len(payments) else payments["amount_gbp"]
    n = int(len(found))
    return (_round(found.median()) if n >= MIN_PAYMENTS else None), n


def profiles(frames: dict) -> list[dict]:
    """One row per leg with enough days, for ml_destination_profiles."""
    days, bases, payments = frames["days"], frames["static_bases"], frames["payments"]
    rows, reference = [], None
    for leg in find_legs(days, bases):
        dates = used_dates(leg, days)
        if len(dates) < MIN_DAYS:
            continue
        mine = days[days["date"].isin(dates)]
        if reference is None:                   # typical prices in the first country that has a profile
            there = [d for other in find_legs(days, bases) if other["country_code"] == leg["country_code"]
                     for d in used_dates(other, days)]
            paid = payments[payments["date"].isin(there)]
            reference = (leg["country_code"], {name: _typical(paid, pick)[0] for name, pick in COSTS.items()})
        paid = payments[payments["date"].isin(dates)]
        costs = {}
        for name, pick in COSTS.items():
            price, n = _typical(paid, pick)
            first = reference[1][name]
            costs[name] = {"median": price, "n": n,
                           "vs_first": _round(price / first) if price is not None and first else None}
        features = {
            "kind": leg["kind"], "days": len(leg["dates"]), "used_days": len(dates),
            "measures": {m: _measure(mine[m], m in MEANS) for m in MEASURES},
            "spend": _spend(days, payments, dates),
            "costs": costs, "first_country": reference[0],
        }
        rows.append({"country_code": leg["country_code"], "leg_start_date": leg["dates"][0],
                     "leg_end_date": None if leg["open"] else leg["dates"][-1], "cluster_label": None,
                     "features": features, "dates": dates})
    return rows


def _scales(frames: dict, rows: list[dict]) -> dict:
    """The spread of each measure over every day of the trip that is in a leg."""
    days, payments = frames["days"], frames["payments"]
    dates = [d for r in rows for d in r["dates"]]
    mine = days[days["date"].isin(dates)]
    out = {m: float(mine[m].dropna().std(ddof=0)) for m in MEASURES if mine[m].notna().sum() >= MIN_DAYS}
    spend = _daily_spend(days, payments, dates)
    if len(spend) >= MIN_DAYS:
        out[SPEND] = float(spend.std(ddof=0))
    return {m: s for m, s in out.items() if s > 0}


def _values(features: dict) -> dict:
    out = {m: v["value"] for m, v in features["measures"].items() if v["n"] >= MIN_COMPARE}
    if features["spend"]["days"] >= MIN_COMPARE:
        out[SPEND] = features["spend"]["per_day"]
    return out


def _distance(a: dict, b: dict, scales: dict) -> tuple[float, str] | None:
    """(how far apart two legs are, in trip-wide spreads, and the measure that differs most)."""
    gaps = {m: (a[m] - b[m]) / s for m, s in scales.items() if a.get(m) is not None and b.get(m) is not None}
    if len(gaps) < MIN_SHARED:
        return None
    return float(np.sqrt(np.mean(np.square(list(gaps.values()))))), max(gaps, key=lambda m: abs(gaps[m]))


def _groups(matrix: np.ndarray) -> list[int] | None:
    """Average-linkage groups, the number of them chosen by silhouette."""
    from sklearn.cluster import AgglomerativeClustering
    from sklearn.metrics import silhouette_score
    best = None
    for k in range(2, min(MAX_GROUPS, len(matrix) - 1) + 1):
        found = AgglomerativeClustering(n_clusters=k, metric="precomputed", linkage="average").fit_predict(matrix)
        score = silhouette_score(matrix, found, metric="precomputed")
        if best is None or score > best[0]:
            best = (score, found)
    if best is None:
        return None
    order: dict = {}
    return [order.setdefault(label, len(order) + 1) for label in best[1]]      # 1 is the earliest leg's group


def _finish(rows: list[dict]) -> list[dict]:
    return [{**{k: v for k, v in r.items() if k not in ("dates", "features")},
             "features_json": json.dumps(r["features"], sort_keys=True)} for r in rows]


def predict(artefact, frames: dict) -> list[dict]:
    rows = profiles(frames)
    scales = _scales(frames, rows) if rows else {}
    values = [_values(r["features"]) for r in rows]
    matrix = np.full((len(rows), len(rows)), np.nan)
    for i, row in enumerate(rows):
        closest = []
        for j, other in enumerate(rows):
            if i == j:
                continue
            found = _distance(values[i], values[j], scales)
            if found is None:
                continue
            matrix[i, j] = found[0]
            closest.append({"country_code": other["country_code"], "start": other["leg_start_date"],
                            "distance": _round(found[0]), "differs": found[1]})
        row["features"]["closest"] = sorted(closest, key=lambda c: (c["distance"], c["start"]))
    if len(rows) >= GROUP_LEGS:
        far = np.nanmax(matrix) if np.isfinite(matrix).any() else 1.0
        matrix = np.where(np.isnan(matrix), far, matrix)        # nothing to compare on: as far as any
        np.fill_diagonal(matrix, 0.0)
        for row, group in zip(rows, _groups(matrix) or []):
            row["cluster_label"] = f"Group {group}"
    return _finish(rows)


def simple(frames: dict) -> list[dict]:
    return _finish(profiles(frames))


def score(predicted, actual) -> dict:
    return {}
