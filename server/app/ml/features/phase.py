"""
ml/features/phase.py
~~~~~~~~~~~~~~~~~~~~
The trip phase rule: every day is ``settled``, ``moving`` or ``transit``, from where the owner slept.

Two readings, kept apart:

* ``phase_as_of`` uses only the nights up to each day. A model that predicts must use this one.
* ``day_phases`` over ``stretches`` looks back: once a place reaches SETTLED_NIGHTS of the last WINDOW_NIGHTS, the
  stretch starts at its first night there. This is what ``ml_day_facts.phase``, ``ml_segments`` and the baselines hold.

A day with a flight or a change of country is ``transit``, ends a stretch at once and restarts the count. ``write``
recomputes every day from ml_day_facts, so late uploads move stretches and nothing needs to be remembered. The owner's
answers (ml_labels, kind ``ml_phase_change``) are applied on top: a rejected settled stretch becomes ``moving``, and a
moving stretch the owner says they were settled in becomes ``settled``. A label's ``phase`` is the phase of the card it
answered.
"""
from __future__ import annotations

import json
from collections import Counter
from datetime import date

from ml.features import purpose
from ml.features.common import BASE_RADIUS_M, Days, dist, iso

WINDOW_NIGHTS = 14
SETTLED_NIGHTS = 9
KIND = "ml_phase_change"
RULE_VERSION = "phase-rule-1"


def _spots(rows: list[dict]) -> list[int | None]:
    """A spot number for each night's base; bases within BASE_RADIUS_M of a spot's first base are that spot."""
    anchors: list[dict] = []
    out: list[int | None] = []
    for row in rows:
        if row["base_lat"] is None:
            out.append(None)
            continue
        base = {"latitude": row["base_lat"], "longitude": row["base_lon"]}
        spot = next((i for i, a in enumerate(anchors) if dist(a, base) <= BASE_RADIUS_M), None)
        if spot is None:
            anchors.append(base)
            spot = len(anchors) - 1
        out.append(spot)
    return out


def _qualifying(rows: list[dict], spots: list) -> list[tuple[int, list[int], int] | None]:
    """For each day, (spot, its nights in the window, the run of days since the last transit) if it is settled."""
    out, lo, run = [], 0, 0
    for i, row in enumerate(rows):
        if row["was_in_transit"]:
            lo, run = i + 1, run + 1
            out.append(None)
            continue
        nights = range(max(lo, i - WINDOW_NIGHTS + 1), i + 1)
        counts = Counter(spots[j] for j in nights if spots[j] is not None)
        best = counts.most_common(1)
        if best and best[0][1] >= SETTLED_NIGHTS:
            out.append((best[0][0], [j for j in nights if spots[j] == best[0][0]], run))
        else:
            out.append(None)
    return out


def phase_as_of(rows: list[dict]) -> list[str]:
    """Each day's phase as it could be known that night. ``rows`` are consecutive days in date order."""
    qualifying = _qualifying(rows, _spots(rows))
    return ["transit" if r["was_in_transit"] else "settled" if q else "moving" for r, q in zip(rows, qualifying)]


def stretches(rows: list[dict]) -> list[dict]:
    """The settled stretches, looking back: ``first`` and ``last`` are indexes into ``rows``. A stretch is ``open`` when
    the latest day still counts towards it."""
    spots = _spots(rows)
    found: list[dict] = []
    for i, q in enumerate(_qualifying(rows, spots)):
        if q is None:
            continue
        spot, nights, run = q
        last = found[-1] if found else None
        if last and last["spot"] == spot and last["run"] == run and nights[0] <= last["last"] + 1:
            last["last"], last["until"] = max(last["last"], nights[-1]), i
        else:
            found.append({"spot": spot, "run": run, "first": nights[0], "last": nights[-1], "until": i})
    for stretch in found:
        stretch["open"] = stretch["until"] == len(rows) - 1
        if stretch["open"]:                # a night away that is not over yet stays inside the stretch
            stretch["last"] = len(rows) - 1
    found.sort(key=lambda s: s["first"])
    for earlier, later in zip(found, found[1:]):
        if earlier["last"] >= later["first"]:
            earlier["last"] = max((j for j in range(earlier["first"], later["first"]) if spots[j] == earlier["spot"]),
                                  default=earlier["first"] - 1)
            earlier["open"] = False
    out = []
    for s in found:
        if s["last"] >= s["first"]:
            nights = [j for j in range(s["first"], s["last"] + 1) if spots[j] == s["spot"]]
            out.append({"first": s["first"], "last": s["last"], "open": s["open"], "nights": len(nights),
                        "away_nights": s["last"] - s["first"] + 1 - len(nights), "base_nights": nights})
    return out


def day_phases(rows: list[dict], found: list[dict]) -> list[str]:
    inside = {j for s in found for j in range(s["first"], s["last"] + 1)}
    return ["transit" if r["was_in_transit"] else "settled" if i in inside else "moving" for i, r in enumerate(rows)]


def labels(conn) -> list[dict]:
    """The owner's live answers about stretches, oldest first: value, phase asked about, first and last date, name,
    when."""
    out = []
    for value, detail, created in conn.execute(
            "SELECT value, detail_json, created_at FROM ml_labels WHERE kind = ? AND superseded_by IS NULL ORDER BY id",
            (KIND,)):
        d = json.loads(detail or "{}")
        if d.get("phase") == "state":      # about a learned type of day, not a stretch
            continue
        out.append({"value": value, "phase": d.get("phase") or "settled", "first": d.get("first"), "last": d.get("last"),
                    "name": d.get("name"), "at": created})
    return out


def covers(span: dict, first: str, last: str) -> bool:
    """Whether ``span`` (``first`` and ``last`` dates) takes in at least half of the days from ``first`` to ``last``.
    Moving stretches have no one spot, so this is how an answer or a card is matched to one."""
    start, end, lo, hi = (date.fromisoformat(d) for d in (first, last, span["first"], span["last"]))
    return 2 * ((min(end, hi) - max(start, lo)).days + 1) >= (end - start).days + 1


def _said_settled(rows: list[dict], found: list[dict], answers: list[dict]) -> list[dict]:
    """The stretches the owner says they were settled in where the rule had them moving. Transit days stay transit."""
    taken = {j for s in found for j in range(s["first"], s["last"] + 1)}
    out = []
    for answer in (a for a in answers if a["value"] == "was_settled"):
        runs: list[list[int]] = []
        for j, row in enumerate(rows):
            if answer["first"] <= row["date"] <= answer["last"] and not row["was_in_transit"] and j not in taken:
                if runs and runs[-1][-1] == j - 1:
                    runs[-1].append(j)
                else:
                    runs.append([j])
                taken.add(j)
        out += [{"first": r[0], "last": r[-1], "open": False, "nights": len(r), "away_nights": 0, "base_nights": r,
                 "said_at": answer["at"]} for r in runs]
    return out


def day_rows(conn) -> list[dict]:
    """The day facts the rule reads, every day in date order."""
    cur = conn.execute("SELECT date, base_place_id, base_lat, base_lon, was_in_transit, country_code, phase "
                       "FROM ml_day_facts ORDER BY date")
    names = [c[0] for c in cur.description]
    return [dict(zip(names, r)) for r in cur.fetchall()]


def matcher(rows: list[dict]):
    """same(a, b): whether two date ranges (dicts with ``first`` and ``last``) are the same stretch, because they
    overlap and were spent mostly at the same spot. Overlap alone is not enough: a stretch answered while it was open
    can include a night at the next place."""
    spots = _spots(rows)

    def spot(r):
        return _mode(s for s, row in zip(spots, rows) if r["first"] <= row["date"] <= r["last"])

    def same(a, b) -> bool:
        if a["first"] > b["last"] or b["first"] > a["last"]:
            return False
        one, other = spot(a), spot(b)
        return one is None or other is None or one == other
    return same


def _mode(values) -> object:
    counts = Counter(v for v in values if v is not None)
    return counts.most_common(1)[0][0] if counts else None


def write(conn) -> dict:
    """Recompute every day's phase and the rule's segments. The caller commits."""
    rows = day_rows(conn)
    answers, same = labels(conn), matcher(rows)
    worked = purpose.answers(conn)

    def about(stretch, value=None):
        dates = {"first": rows[stretch["first"]]["date"], "last": rows[stretch["last"]]["date"]}
        return [a for a in answers if a["phase"] == "settled" and (value is None or a["value"] == value)
                and same(a, dates)]

    found = [s for s in stretches(rows) if not about(s, "not_a_change")]
    found += _said_settled(rows, found, answers)
    moving = [a for a in answers if (a["phase"], a["value"]) in
              (("moving", "confirm"), ("moving", "rename"), ("settled", "not_a_change"))]
    phases = day_phases(rows, found)
    changed = [(p, r["date"]) for r, p in zip(rows, phases) if r["phase"] != p]
    conn.executemany("UPDATE ml_day_facts SET phase = ? WHERE date = ?", changed)

    conn.execute("DELETE FROM ml_segments WHERE source = 'rule'")
    owner = {j: n for n, s in enumerate(found) for j in range(s["first"], s["last"] + 1) if not rows[j]["was_in_transit"]}
    days = Days(conn)
    start = 0
    for i in range(1, len(rows) + 1):
        if i < len(rows) and (phases[i], owner.get(i)) == (phases[start], owner.get(start)):
            continue
        stretch = found[owner[start]] if start in owner else None
        first, last = rows[start]["date"], rows[i - 1]["date"]
        detail = {"first": first, "last": last, "days": i - start}
        confirmed = place = None
        if stretch and "said_at" in stretch:
            detail.update(open=False, nights=stretch["nights"], away_nights=0, said_settled=True, name=None)
            confirmed = stretch["said_at"]
            place = _mode(rows[j]["base_place_id"] for j in stretch["base_nights"])
        elif stretch:
            said = about(stretch)
            detail.update(open=stretch["open"], nights=stretch["nights"], away_nights=stretch["away_nights"])
            detail["name"] = next((a["name"] for a in reversed(said) if a["name"]), None)
            confirmed = next((a["at"] for a in reversed(said) if a["value"] in ("confirm", "rename")), None)
            place = _mode(rows[j]["base_place_id"] for j in stretch["base_nights"])
        if stretch:                       # working or exploring: what the data says, then what the owner said
            detail.update(purpose.read(conn, first, last, place))
            told = [a for a in worked if same(a, {"first": first, "last": last})]
            if told:
                detail.update(purpose=told[-1]["value"], purpose_confirmed=True)
        elif phases[start] == "moving":
            said = [a for a in moving if covers(a, first, last)]
            detail["name"] = next((a["name"] for a in reversed(said) if a["name"]), None)
            confirmed = said[-1]["at"] if said else None
        conn.execute(
            "INSERT INTO ml_segments (start_ts, end_ts, label, model_version, source, confirmed_at, base_place_id, "
            "country_code, detail_json) VALUES (?, ?, ?, ?, 'rule', ?, ?, ?, ?)",
            (iso(days.bounds(first)[0]), iso(days.bounds(last)[1]), phases[start], RULE_VERSION, confirmed, place,
             _mode(rows[j]["country_code"] for j in range(start, i)), json.dumps(detail)))
        start = i
    return {"days": len(rows), "settled_stretches": len(found), "changed": len(changed)}
