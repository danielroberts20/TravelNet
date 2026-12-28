"""Destination profiles, on invented days only."""
import json
from datetime import date, timedelta

import pandas as pd

from ml.location.destinations import model


def day(n: int) -> str:
    return (date(2030, 1, 1) + timedelta(days=n)).isoformat()


def frames(stretches, bases=(), transit=(), payments=(), **values):
    """stretches: (country, days) in order. Measures default to 1.0 unless given as name=function of the day."""
    rows, n = [], 0
    for country, length in stretches:
        for _ in range(length):
            row = {"date": day(n), "country_code": country, "transit": int(n in transit), "spend_complete": 1,
                   **{m: 1.0 for m in model.MEASURES}}
            row.update({m: f(n) for m, f in values.items()})
            rows.append(row)
            n += 1
    return {
        "days": pd.DataFrame(rows, columns=list(model.DAY_COLUMNS)),
        "static_bases": pd.DataFrame([{"first": day(a), "last": day(b), "open": o} for a, b, o in bases],
                                     columns=list(model.BASE_COLUMNS)),
        "payments": pd.DataFrame([{"date": day(d), "category": c, "sub_category": s, "amount_gbp": v}
                                  for d, c, s, v in payments], columns=list(model.PAYMENT_COLUMNS)),
    }


def profile(row):
    return json.loads(row["features_json"])


def legs(f):
    return [(leg["country_code"], leg["kind"], leg["dates"][0], leg["dates"][-1], leg["open"])
            for leg in model.find_legs(f["days"], f["static_bases"])]


def test_a_long_base_is_its_own_leg_and_the_other_days_are_one():
    f = frames([("aa", 40), ("bb", 20)], bases=[(5, 24, False), (40, 59, True)])
    assert legs(f) == [("aa", "road", day(0), day(39), False), ("aa", "base", day(5), day(24), False),
                       ("bb", "base", day(40), day(59), True)]


def test_a_short_base_does_not_split_a_country():
    f = frames([("aa", 40)], bases=[(5, 17, False)])
    assert legs(f) == [("aa", "country", day(0), day(39), True)]


def test_first_days_and_transit_days_are_left_out():
    f = frames([("aa", 10), ("bb", 10)], transit=(5, 10))
    first, second = model.find_legs(f["days"], f["static_bases"])
    assert model.used_dates(first, f["days"]) == [day(n) for n in (3, 4, 6, 7, 8, 9)]
    assert model.used_dates(second, f["days"]) == [day(n) for n in range(13, 20)]


def test_a_leg_too_short_has_no_profile():
    rows = model.predict(None, frames([("aa", 10), ("bb", 3)]))
    assert [r["country_code"] for r in rows] == ["aa"]


def test_missing_sources_leave_a_measure_empty():
    f = frames([("aa", 12)], mood=lambda n: 0.5 if n == 4 else None, sleep_hours=lambda n: None)
    f["days"]["spend_complete"] = 0
    out = profile(model.predict(None, f)[0])
    assert out["measures"]["mood"] == {"value": None, "low": None, "high": None, "n": 1}
    assert out["measures"]["sleep_hours"]["n"] == 0
    assert out["spend"] == {"days": 0, "per_day": None, "categories": {}}
    assert all(c["median"] is None for c in out["costs"].values())


def test_one_leg_has_nothing_to_compare_with():
    rows = model.predict(None, frames([("aa", 12)]))
    assert profile(rows[0])["closest"] == [] and rows[0]["cluster_label"] is None
    assert rows[0]["leg_end_date"] is None


def test_spend_counts_complete_days_only():
    f = frames([("aa", 13)], payments=[(3, "Groceries", "", 40.0), (4, "Groceries", "", 1000.0)])
    f["days"].loc[4, "spend_complete"] = 0
    out = profile(model.predict(None, f)[0])["spend"]
    assert out == {"days": 9, "per_day": 4.44, "categories": {"Groceries": 4.44}}


def test_typical_prices_are_set_against_the_first_country():
    paid = [(n, "Food & Dining", "Restaurant", 10.0) for n in range(3, 8)]
    paid += [(n, "Food & Dining", "Bar / Pub", 4.0) for n in range(3, 8)]
    paid += [(n, "Food & Dining", "Restaurant", 15.0) for n in range(13, 18)]
    first, second = (profile(r) for r in model.predict(None, frames([("aa", 10), ("bb", 10)], payments=paid)))
    assert second["first_country"] == "aa"
    assert second["costs"]["eating_out"] == {"median": 15.0, "n": 5, "vs_first": 1.5}
    assert first["costs"]["drinks"] == {"median": 4.0, "n": 5, "vs_first": 1.0}
    assert second["costs"]["drinks"] == {"median": None, "n": 0, "vs_first": None}


def alike_frames(n_legs):
    """Countries of 10 days. Even ones are quiet and odd ones busy."""
    def level(low, high):
        return lambda n: (high if (n // 10) % 2 else low) + (n % 3) * 0.1
    return frames([(f"c{i}", 10) for i in range(n_legs)], steps=level(3000, 12000), distance_km=level(2, 20),
                  hours_away=level(2, 9), places_visited=level(1, 5))


def test_the_closest_leg_is_the_one_that_was_like_it():
    rows = model.predict(None, alike_frames(3))
    assert [c["country_code"] for c in profile(rows[0])["closest"]] == ["c2", "c1"]
    assert all(r["cluster_label"] is None for r in rows)


def test_a_figure_from_a_few_days_does_not_say_how_alike_legs_are():
    f = alike_frames(3)
    f["days"]["mood"] = [1.0 if n in (3, 4, 5) else (-1.0 if n >= 10 else None) for n in range(30)]
    closest = profile(model.predict(None, f)[0])["closest"]
    assert all(c["differs"] != "mood" for c in closest)


def test_legs_are_grouped_from_eight():
    rows = model.predict(None, alike_frames(8))
    assert [r["cluster_label"] for r in rows] == ["Group 1", "Group 2"] * 4
    assert all(r["cluster_label"] is None for r in model.simple(alike_frames(8)))


def test_a_profile_holds_no_place_or_coordinate():
    out = profile(model.predict(None, frames([("aa", 12)]))[0])
    assert set(out) == {"kind", "days", "used_days", "measures", "spend", "costs", "first_country", "closest"}
