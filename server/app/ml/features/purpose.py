"""
ml/features/purpose.py
~~~~~~~~~~~~~~~~~~~~~~
Whether a settled stretch was spent working or exploring. A detail on the stretch, never a phase, so the phase
baselines do not change.

A stretch is ``working`` if pay arrived during it, or if in some Monday to Friday week, MIN_DAYS days had MIN_HOURS or
more daytime hours at one known place that is not the base. Otherwise it is ``exploring``. The owner's answer
(ml_labels, kind ``ml_stretch_purpose``) wins over both.
"""
from __future__ import annotations

import json
from collections import Counter
from datetime import date

KIND = "ml_stretch_purpose"
PAY = ("Salary", "Bonus")                  # sub-categories of Income; refunds, interest and repayments are not pay
DAY_HOURS = (7, 19)                        # local hours 07:00 to 18:59
MIN_HOURS = 4
MIN_DAYS = 3


def pay_count(conn, first: str, last: str) -> int:
    """Payments of pay dated inside the stretch."""
    return conn.execute(
        "SELECT COUNT(*) FROM transactions WHERE category = 'Income' AND sub_category IN (?, ?) AND amount > 0 "
        "AND COALESCE(is_internal, 0) = 0 AND COALESCE(state, '') NOT IN ('REVERTED', 'DECLINED', 'FAILED') "
        "AND substr(timestamp, 1, 10) BETWEEN ? AND ?", (*PAY, first, last)).fetchone()[0]


def regular_place(conn, first: str, last: str, base_place_id: int | None) -> dict:
    """The place away from the base with the most long weekdays: ``days`` of them in all, and ``best_week`` in its
    fullest week."""
    found: dict[int, list[str]] = {}
    for place, day in conn.execute(
            "SELECT COALESCE(k.merged_into, h.known_place_id) AS place, h.local_date FROM ml_hour_facts h "
            "LEFT JOIN known_places k ON k.id = h.known_place_id "
            "WHERE h.state = 'known' AND h.local_date BETWEEN ? AND ? AND h.local_hour >= ? AND h.local_hour < ? "
            "GROUP BY place, h.local_date HAVING COUNT(*) >= ? ORDER BY h.local_date",
            (first, last, *DAY_HOURS, MIN_HOURS)):
        if place is not None and place != base_place_id and date.fromisoformat(day).weekday() < 5:
            found.setdefault(place, []).append(day)
    best = {"place_id": None, "days": 0, "best_week": 0}
    for place, days in found.items():
        week = max(Counter(date.fromisoformat(d).isocalendar()[:2] for d in days).values())
        if (week >= MIN_DAYS, len(days)) > (best["best_week"] >= MIN_DAYS, best["days"]):
            best = {"place_id": place, "days": len(days), "best_week": week}
    return best


def read(conn, first: str, last: str, base_place_id: int | None) -> dict:
    """What the data says about one stretch, as kept in its segment's ``detail_json``."""
    pay, place = pay_count(conn, first, last), regular_place(conn, first, last, base_place_id)
    regular = place["best_week"] >= MIN_DAYS
    return {"purpose": "working" if pay or regular else "exploring", "pay": pay,
            "work_place_id": place["place_id"] if regular else None, "work_days": place["days"] if regular else 0}


def answers(conn) -> list[dict]:
    """The owner's live answers, oldest first."""
    out = []
    for value, detail in conn.execute(
            "SELECT value, detail_json FROM ml_labels WHERE kind = ? AND superseded_by IS NULL ORDER BY id", (KIND,)):
        d = json.loads(detail or "{}")
        out.append({"value": value, "first": d.get("first"), "last": d.get("last")})
    return out
