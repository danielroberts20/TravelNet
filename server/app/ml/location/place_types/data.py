"""
ml/location/place_types/data.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Reads for the place types, and the only writer of ml_place_types and ml_place_groupings.

A place's family is, in order: the owner's answer (``ml_labels``), the model where it serves, the rule. A row is closed
(``valid_to``) and a new one opened when the family changes, so what was said before stays readable. The names and
payments are turned into families here, on the Pi: no name or merchant goes to the PC.

A place can also change role. That is only ever what the owner said on a change card, kept in ``ml_labels`` (so it
outlives a rebuild of ml_place_types): roles() and role_on() read it. A row closed for any other reason was a guess or an
answer that was replaced, not a role the place had.
"""
from __future__ import annotations

import json
import math
import re
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from statistics import median
from zoneinfo import ZoneInfo

import pandas as pd

from ml.core.spec import Gate
from ml.features.common import epoch, iso
from ml.location.place_clusters.data import survivors
from ml.location.place_clusters.model import metres
from ml.location.place_types import model

KIND = "ml_place_type"             # the review kind whose answers are the labels
RARE_SHARE = 0.2                   # a place visited on more of the days than this shares them with too much spending
PAY_DAYS = 2                       # days, or payments, before spending says anything
PAY_SHARE = 0.6                    # of the matched payments that must be one family


def labels(conn) -> dict[int, str]:
    """The owner's answer for each place that has one, following merges; the newest wins."""
    live, out = survivors(conn), {}
    for place, value in conn.execute(
            "SELECT entity_id, value FROM ml_labels WHERE kind = ? AND superseded_by IS NULL ORDER BY id", (KIND,)):
        if place in live:
            out[live[place]] = value
    return out


def _local(ts: str, tz: str) -> datetime:
    return datetime.fromtimestamp(epoch(ts), ZoneInfo(tz or "UTC"))


def _sub_places(conn, live: dict) -> dict[int, list]:
    """Each place's typed sub-places, smallest first: (family, is a house, lat, lon, radius, name)."""
    out: dict[int, list] = {}
    for r in conn.execute(
            "SELECT s.known_place_id, s.latitude, s.longitude, s.radius_m, t.name, s.name FROM sub_places s "
            "LEFT JOIN sub_place_types t ON t.id = s.type_id WHERE s.archived_at IS NULL ORDER BY s.radius_m, s.id"):
        kind = (r[4] or "").lower()
        if r[0] in live:
            out.setdefault(live[r[0]], []).append(
                (model.TYPE_FAMILY.get(kind, ""), kind == "house", r[1], r[2], r[3], r[5] or ""))
    return out


def _typed(stops: list, subs: list) -> tuple[str, float, bool]:
    """(family, share of the stops inside a sub-place of it, it is a house) from the place's sub-places."""
    typed = [s for s in subs if s[0]]
    found: Counter = Counter()
    for stop in stops:
        for family, house, lat, lon, radius, _ in typed:
            if lat is not None and radius is not None and metres(stop["lat"], stop["lon"], lat, lon) <= radius:
                found[(family, house)] += 1
                break
    if found:
        (family, house), n = found.most_common(1)[0]
        return family, n / len(stops), house
    families = {(s[0], s[1]) for s in typed}
    if len(families) == 1:
        family, house = next(iter(families))
        return family, 0.0, house
    return "", 0.0, False


def _map(conn) -> dict[int, tuple[str, bool]]:
    out = {}
    for place, raw in conn.execute("SELECT k.id, p.raw_json FROM known_places k JOIN places p ON p.id = k.place_id "
                                   "WHERE p.raw_json IS NOT NULL"):
        found = json.loads(raw)
        out[place] = model.geo_family(found.get("category") or found.get("class"), found.get("type"))
    return out


def _words(text: str) -> str:
    return " " + " ".join(re.findall(r"[a-z0-9]+", (text or "").lower())) + " "


def _same_name(merchant: str, names: list[str]) -> bool:
    m = _words(merchant)
    return any(len(n.strip()) >= 4 and len(m.strip()) >= 4 and (n in m or m in n) for n in map(_words, names))


def _spending(conn, before: str) -> dict[str, list]:
    """Each merchant's payments as (day, category). Bank times are not reliable, so only the day is used."""
    out: dict[str, list] = {}
    for merchant, day, category in conn.execute(
            "SELECT merchant, substr(timestamp, 1, 10), category FROM transactions WHERE COALESCE(merchant, '') != '' "
            "AND amount < 0 AND COALESCE(is_internal, 0) = 0 AND COALESCE(state, '') != 'REVERTED' "
            "AND substr(timestamp, 1, 10) < ?", (before,)):
        out.setdefault(merchant, []).append((day, category))
    return out


def _paid(spending: dict, names: list[str], days: set, rare: bool) -> dict:
    """What was bought at this place: payments on its days to a merchant of its name, or, for a place seldom visited, to
    a merchant paid mostly on those days."""
    found: Counter = Counter()
    for merchant, payments in spending.items():
        there = [(d, c) for d, c in payments if d in days]
        if not there:
            continue
        if not _same_name(merchant, names):
            on, paid_on = {d for d, _ in there}, {d for d, _ in payments}
            if not (rare and len(on) >= PAY_DAYS and len(on) >= 0.5 * len(paid_on)):
                continue
        found.update(model.PAY_FAMILY.get(c, "") for _, c in there)
    total = sum(found.values())
    shares = {f"pay_{f}": found[f] / total if total else 0.0 for f in ("food", "shopping", "transport")}
    top = max((f for f in found if f), key=lambda f: found[f], default="")
    sure = total >= PAY_DAYS and top and found[top] >= PAY_SHARE * total
    return {"pay_family": top if sure else "", **shares}


def changes(conn) -> dict[int, list]:
    """Each place's confirmed changes of role, oldest first: {since, was, now}. An undone answer is not one."""
    live, out = survivors(conn), {}
    for place, value, detail in conn.execute(
            "SELECT entity_id, value, detail_json FROM ml_labels WHERE kind = ? "
            "AND (superseded_by IS NULL OR superseded_by != id) ORDER BY id", (KIND,)):
        found = json.loads(detail or "{}")
        if found.get("change") and place in live:
            out.setdefault(live[place], []).append({"since": found["since"], "was": found["was"], "now": value})
    return {place: sorted(made, key=lambda c: c["since"]) for place, made in out.items()}


def roles(conn, place: int) -> list[dict]:
    """The roles a place has had, oldest first: {family, from, to}. ``from`` is None for the first and ``to`` for the one
    it has now; ``to`` is the first day of the next."""
    place = survivors(conn).get(place, place)
    made, held = changes(conn).get(place, []), current(conn).get(place)
    if not made and not held:
        return []
    families = [c["was"] for c in made] + [held["family"] if held else made[-1]["now"]]
    starts = [None] + [c["since"] for c in made]
    return [{"family": f, "from": a, "to": b} for f, a, b in zip(families, starts, starts[1:] + [None])]


def role_on(conn, place: int, day: str) -> str:
    """The place's family on a local date, or ""."""
    return next((r["family"] for r in reversed(roles(conn, place)) if r["from"] is None or r["from"] <= day), "")


def visit_days(conn, as_of) -> dict[int, list]:
    """Each place's days visited before ``as_of``, in order: (date, slept there or None when unknown, stayed long)."""
    live, today = survivors(conn), iso(as_of.timestamp())[:10]
    mins: Counter = Counter()
    for place, day, stayed in conn.execute("SELECT known_place_id, local_date, duration_mins FROM ml_stay_points "
                                           "WHERE local_date < ? AND known_place_id IS NOT NULL", (today,)):
        if place in live:
            mins[(live[place], day)] += stayed
    # Where each night was spent: 0 for somewhere with no pin, no entry when it is not known (carried, or in transit).
    bases = {day: live.get(place, 0) for day, place in conn.execute(
        "SELECT date, base_place_id FROM ml_day_facts WHERE base_lat IS NOT NULL "
        "AND COALESCE(base_carried, 0) = 0 AND COALESCE(was_in_transit, 0) = 0")}
    out: dict[int, list] = {}
    for (place, day), stayed in sorted(mins.items()):
        night, next_night = bases.get(day), bases.get((date.fromisoformat(day) + timedelta(days=1)).isoformat())
        slept = True if place in (night, next_night) else None if None in (night, next_night) else False
        out.setdefault(place, []).append((day, slept, stayed >= model.LONG_MINS))
    return out


def build(conn, as_of) -> dict:
    """One row for each place that has a stop before ``as_of``. A place that changed role is described by its visits since
    the change, which is what the owner's latest answer is about."""
    spans = {place: (made[-1]["since"], "") for place, made in changes(conn).items()}
    return {"places": pd.DataFrame(evidence(conn, as_of, spans), columns=model.COLUMNS)}


def evidence(conn, as_of, spans: dict, only: bool = False) -> list[dict]:
    """The rows of build(). ``spans`` limits a place to local dates [from, to), "" meaning no limit; with ``only``, just
    those places are read."""
    live, before = survivors(conn), iso(as_of.timestamp())
    today = before[:10]
    stops: dict[int, list] = {}
    all_days = set()
    for r in conn.execute("SELECT known_place_id, start_ts, local_date, tz, lat, lon, duration_mins, feature_version "
                          "FROM ml_stay_points WHERE start_ts < ? ORDER BY start_ts", (before,)):
        all_days.add(r[2])
        if r[0] in live and _within(spans, live[r[0]], r[2]) and (not only or live[r[0]] in spans):
            stops.setdefault(live[r[0]], []).append(
                {"ts": r[1], "date": r[2], "tz": r[3], "lat": r[4], "lon": r[5], "mins": r[6], "version": r[7]})

    nights: Counter = Counter()
    bases = {}
    for day, place, lat, lon, carried, transit in conn.execute(
            "SELECT date, base_place_id, base_lat, base_lon, base_carried, was_in_transit FROM ml_day_facts "
            "WHERE date < ?", (today,)):
        if lat is not None:
            bases[day] = (lat, lon)
        if place in live and not carried and not transit and _within(spans, live[place], day):
            nights[live[place]] += 1

    names = {r[0]: r[1] or "" for r in conn.execute("SELECT id, label FROM known_places")}
    subs, on_map, spending, answered = _sub_places(conn, live), _map(conn), _spending(conn, today), labels(conn)
    rows = []
    for place, found in sorted(stops.items()):
        days = sorted({s["date"] for s in found})
        local = [_local(s["ts"], s["tz"]) for s in found]
        angle = [2 * math.pi * (t.hour + t.minute / 60) / 24 for t in local]
        ordinals = [date.fromisoformat(d).toordinal() for d in days]
        away = [float(metres(s["lat"], s["lon"], *bases[s["date"]])) / 1000 for s in found if s["date"] in bases]
        typed, share, house = _typed(found, subs.get(place, []))
        geo, weak = on_map.get(place, ("", False))
        own = [names.get(place, ""), *(s[5] for s in subs.get(place, []))]
        rows.append({
            "date": days[-1], "place": place, "n_stays": len(found), "n_days": len(days),
            "med_mins": median(s["mins"] for s in found), "total_hours": sum(s["mins"] for s in found) / 60,
            "arrive_sin": sum(map(math.sin, angle)) / len(angle), "arrive_cos": sum(map(math.cos, angle)) / len(angle),
            "weekday_share": sum(t.weekday() < 5 for t in local) / len(local),
            "nights": min(nights[place], len(days)),
            "gap_days": median(b - a for a, b in zip(ordinals, ordinals[1:])) if len(ordinals) > 1 else 0,
            "km_from_base": median(away) if away else 0.0,
            "type_family": typed, "type_share": share, "type_house": int(house),
            "geo_family": geo, "geo_weak": int(weak), "name_family": model.name_family(names.get(place, "")),
            **_paid(spending, own, set(days), len(days) <= RARE_SHARE * len(all_days)),
            "label": answered.get(place, ""), "feature_version": max(s["version"] for s in found),
        })
    return rows


def _within(spans: dict, place: int, day: str) -> bool:
    start, end = spans.get(place, ("", ""))
    return day >= start and (not end or day < end)


def gate(conn) -> Gate:
    if not conn.execute("SELECT 1 FROM ml_stay_points WHERE known_place_id IS NOT NULL LIMIT 1").fetchone():
        return Gate(False, False, "Waiting for stops at named places.")
    given = labels(conn)
    learned = model.learned_families(given.values())
    if len(learned) >= model.LEARNED_MIN:
        return Gate(True, True, "Learns place types from your answers.")
    return Gate(False, True, f"Guessing by a rule until {model.LEARNED_MIN} types have {model.LABELS_EACH} answers each; "
                             f"{len(given)} places answered so far.")


def actuals(conn, pending) -> dict:
    return {}


def current(conn) -> dict[int, dict]:
    """The open row of each place."""
    return {r["known_place_id"]: dict(r) for r in conn.execute(
        "SELECT id, known_place_id, family, confidence, source, run_id, valid_from FROM ml_place_types "
        "WHERE valid_to IS NULL")}


def set_family(conn, place: int, old: dict | None, new: tuple | None, run_id=None, now: str | None = None) -> None:
    """Make ``new`` (family, confidence, source) the place's open row, or close it when None."""
    now = now or iso(datetime.now(timezone.utc).timestamp())
    if old and new and old["family"] == new[0]:
        conn.execute("UPDATE ml_place_types SET confidence = ?, source = ?, run_id = ? WHERE id = ?",
                     (new[1], new[2], run_id, old["id"]))
        return
    if old:
        conn.execute("UPDATE ml_place_types SET valid_to = ? WHERE id = ?", (now, old["id"]))
    if not new:
        return
    first = conn.execute("SELECT MIN(start_ts) FROM ml_stay_points WHERE known_place_id = ?", (place,)).fetchone()[0]
    ever = conn.execute("SELECT 1 FROM ml_place_types WHERE known_place_id = ?", (place,)).fetchone()
    conn.execute("INSERT INTO ml_place_types (known_place_id, family, confidence, source, run_id, valid_from) "
                 "VALUES (?, ?, ?, ?, ?, ?)", (place, new[0], new[1], new[2], run_id, now if ever else first or now))


def change_role(conn, place: int, held: dict | None, was: str, new: str, since: str) -> None:
    """The place was ``was`` until ``since`` and has been ``new`` from then: close the one row and open the other."""
    now, start = iso(datetime.now(timezone.utc).timestamp()), f"{since}T00:00:00Z"
    if held and held["family"] == was and held["valid_from"] < start:
        conn.execute("UPDATE ml_place_types SET valid_to = ? WHERE id = ?", (start, held["id"]))
    else:                       # the open guess had already moved on, so the old role needs its own closed row
        if held:
            conn.execute("UPDATE ml_place_types SET valid_to = ? WHERE id = ?", (now, held["id"]))
        first = conn.execute("SELECT MIN(start_ts) FROM ml_stay_points WHERE known_place_id = ?", (place,)).fetchone()[0]
        conn.execute("INSERT INTO ml_place_types (known_place_id, family, confidence, source, valid_from, valid_to) "
                     "VALUES (?, ?, 1.0, 'label', ?, ?)", (place, was, min(first or start, start), start))
    conn.execute("INSERT INTO ml_place_types (known_place_id, family, confidence, source, valid_from) "
                 "VALUES (?, ?, 1.0, 'label', ?)", (place, new, start))


def store(conn, run_id, rows) -> None:
    """Bring ml_place_types up to these answers, the owner's own over them."""
    desired = {r["known_place_id"]: (r["family"], r["confidence"], r["source"] if run_id else "rule") for r in rows}
    desired.update({place: (value, 1.0, "label") for place, value in labels(conn).items()})
    held = current(conn)
    for place in sorted(set(desired) | set(held)):
        new = desired.get(place)
        set_family(conn, place, held.get(place), new,
                   run_id if new and new[2] == "model" else None)


def weekly_grouping(conn, as_of: datetime | None = None) -> dict | None:
    """Group the places once a week, and record how the groups agree with the week before."""
    as_of = as_of or datetime.now(timezone.utc)
    year, week, _ = as_of.isocalendar()
    key = f"{year}-W{week:02d}"
    if conn.execute("SELECT 1 FROM ml_place_groupings WHERE week = ?", (key,)).fetchone():
        return None
    found = model.group_places(build(conn, as_of)["places"])
    if found is None:
        return None
    before = latest_grouping(conn)
    same = model.agreement(before["groups"], found["groups"]) if before else None
    conn.execute("INSERT INTO ml_place_groupings (week, method, n_groups, n_places, steadiness, agreement, groups_json) "
                 "VALUES (?, ?, ?, ?, ?, ?, ?)",
                 (key, found["method"], found["n_groups"], found["n_places"], found["steadiness"], same,
                  json.dumps(found["groups"])))
    return {"week": key, "method": found["method"], "groups": found["n_groups"], "agreement": same}


def latest_grouping(conn) -> dict | None:
    row = conn.execute("SELECT groups_json FROM ml_place_groupings ORDER BY week DESC LIMIT 1").fetchone()
    return {"groups": {int(k): v for k, v in json.loads(row[0]).items()}} if row else None
