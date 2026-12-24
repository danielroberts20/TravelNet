"""
ml/spend_anomalies.py
~~~~~~~~~~~~~~~~~~~~~
Spending anomalies, rule version 1. Two levels, both judged only on days before the one being scored:

* payment: an amount far above what that category usually costs. A robust z score (median and scaled MAD of the log
  amount) against every earlier payment in the category, blended with the same country's payments when there are enough.
  It must also be above the category's earlier 95th percentile and at least MIN_GBP.
* day: a day's total far above the days before it, with a weekday effect. Rent and travel bookings are left out, because
  one booking would otherwise decide the day.

Only unusually high spend is flagged. Nothing here writes to the database; database/review/unusual_spend_scan.py does.
"""
from __future__ import annotations

import math
from bisect import bisect_right
from collections import defaultdict
from datetime import date, datetime, timezone

import numpy as np

from database.transaction.states import moved_money
from database.transaction.visits import mark_visits

RULE_VERSION = "spend-rule-1"

NOT_SPENDING = {"Transfers", "Savings & Investments", "Debt Repayment"}   # money moved, not spent
LUMPY = {"Housing", "Travel & Leisure"}                                   # left out of day totals
Z_FLAG = 2.5
MIN_GBP = 20.0
MIN_CATEGORY_N = 10          # earlier payments in the category before any is judged
MIN_COUNTRY_N = 5            # earlier payments in the country before it has a say
SHRINK = 10                  # weight of the all-country figures against the country's own
SPREAD_FLOOR = 0.35          # of the log amount; stops a very regular category flagging small changes
DAY_WINDOW = 56
DAY_MIN_HISTORY = 28
DAY_DOMINATED = 0.5          # a day flag is dropped when one flagged payment is at least this share of the day


def load(conn) -> tuple[list[dict], dict[str, dict]]:
    """(spending payments, days). A payment split over currencies is one payment. ``day`` is the local date."""
    rows = [dict(r) for r in conn.execute(
        f"""SELECT id, source, currency, amount, amount_gbp, timestamp, description, merchant, payee, category
            FROM transactions
            WHERE is_internal = 0 AND is_interest = 0 AND {moved_money()} AND COALESCE(state, '') != 'PENDING'
              AND amount_gbp < 0
            ORDER BY timestamp, id""").fetchall()]
    days = {r["date"]: {"country": r["country_code"], "start": r["utc_start"], "end": r["utc_end"]}
            for r in conn.execute("SELECT date, country_code, utc_start, utc_end FROM daily_summary ORDER BY date").fetchall()}
    return payments(rows, days), days


def payments(rows: list[dict], days: dict[str, dict]) -> list[dict]:
    mark_visits(rows)
    spans = sorted((d["start"], d["end"], day) for day, d in days.items() if d["start"] and d["end"])
    starts = [s[0] for s in spans]

    def local_day(ts: str) -> str:
        i = bisect_right(starts, ts) - 1
        return spans[i][2] if i >= 0 and ts < spans[i][1] else ts[:10]

    out: dict[str, dict] = {}
    for r in rows:
        p = out.get(r["visit"])
        if p is None:
            day = local_day(r["timestamp"])
            p = out[r["visit"]] = {"ref": r["visit"], "day": day, "timestamp": r["timestamp"], "gbp": 0.0,
                                   "category": r["category"], "name": r["merchant"] or r["payee"] or r["description"] or "",
                                   "country": (days.get(day) or {}).get("country"), "rows": []}
        p["gbp"] += -r["amount_gbp"]
        p["rows"].append([r["id"], r["source"], r["currency"]])
    return sorted(out.values(), key=lambda p: (p["day"], p["timestamp"]))


def _log_stats(amounts: list[float]) -> tuple[float, float]:
    a = np.log(np.array(amounts))
    median = float(np.median(a))
    return median, max(1.4826 * float(np.median(np.abs(a - median))), SPREAD_FLOOR)


def payment_flags(spend: list[dict]) -> list[dict]:
    by_day: dict[str, list[dict]] = defaultdict(list)
    for p in spend:
        if p["category"] and p["category"] not in NOT_SPENDING:     # an uncategorised payment waits for its category
            by_day[p["day"]].append(p)
    by_category: dict[str, list[float]] = defaultdict(list)
    by_country: dict[tuple, list[float]] = defaultdict(list)
    flags = []
    for day in sorted(by_day):
        for p in by_day[day]:
            earlier = by_category[p["category"]]
            if len(earlier) < MIN_CATEGORY_N or p["gbp"] < MIN_GBP:
                continue
            median, spread = _log_stats(earlier)
            local = by_country[p["country"], p["category"]]
            if len(local) >= MIN_COUNTRY_N:
                w = len(local) / (len(local) + SHRINK)
                local_median, local_spread = _log_stats(local)
                median, spread = w * local_median + (1 - w) * median, w * local_spread + (1 - w) * spread
            z = (math.log(p["gbp"]) - median) / spread
            p95 = float(np.percentile(earlier, 95))
            if z >= Z_FLAG and p["gbp"] > p95:
                flags.append({**p, "type": "payment", "z": round(z, 2), "usual_gbp": round(math.exp(median), 2),
                              "p95_gbp": round(p95, 2), "n_category": len(earlier), "n_country": len(local)})
        for p in by_day[day]:          # a day is added to the history only once all of it has been judged
            by_category[p["category"]].append(p["gbp"])
            by_country[p["country"], p["category"]].append(p["gbp"])
    return flags


def day_flags(spend: list[dict], days: dict[str, dict], flagged: list[dict], now: datetime) -> list[dict]:
    if not spend:
        return []
    cutoff = now.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    counted = [p for p in spend if p["category"] not in NOT_SPENDING | LUMPY]
    total: dict[str, float] = defaultdict(float)
    for p in counted:
        total[p["day"]] += p["gbp"]
    first, last = spend[0]["day"], spend[-1]["day"]
    # only days that have finished, and none after the newest payment: statements arrive late
    dates = [d for d in sorted(days) if first <= d <= last and days[d]["end"] and days[d]["end"] <= cutoff]
    value = {d: math.log1p(total.get(d, 0.0)) for d in dates}
    flags = []
    for i, day in enumerate(dates):
        past = dates[max(0, i - DAY_WINDOW): i]
        if len(past) < DAY_MIN_HISTORY:
            continue
        median = float(np.median([value[d] for d in past]))
        weekday = date.fromisoformat(day).weekday()
        same = [value[d] - median for d in past if date.fromisoformat(d).weekday() == weekday]
        effect = float(np.median(same)) * len(same) / (len(same) + 8) if same else 0.0
        residual = np.array([value[d] - median for d in past])
        spread = max(1.4826 * float(np.median(np.abs(residual - np.median(residual)))), SPREAD_FLOOR)
        z = (value[day] - median - effect) / spread
        gbp = total.get(day, 0.0)
        if z < Z_FLAG or gbp < MIN_GBP:
            continue
        if any(f["day"] == day and f["category"] not in LUMPY and f["gbp"] >= DAY_DOMINATED * gbp for f in flagged):
            continue                    # the payment flag already says it
        usual = math.expm1(median + effect)
        country = days[day]["country"]
        near = sorted((d for d in past if days[d]["country"] == country), key=lambda d: (abs(total.get(d, 0.0) - usual), d))
        flags.append({"ref": day, "type": "day", "day": day, "gbp": gbp, "usual_gbp": round(usual, 2), "z": round(z, 2),
                      "country": country, "category": None, "name": "", "rows": [], "n_days": len(past),
                      "normal_days": sorted(near[:3])})
    return flags


def detect(spend: list[dict], days: dict[str, dict], now: datetime) -> list[dict]:
    paid = payment_flags(spend)
    return paid + day_flags(spend, days, paid, now)
