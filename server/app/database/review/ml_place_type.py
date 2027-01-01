"""
database/review/ml_place_type.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The location ``ml_place_type`` kind: "what is this place to you?", one card per place, with the current guess marked so
that agreeing is one tap. An answer is a row in ``ml_labels`` and sets the place's type at once; Undo supersedes it.

The same kind asks whether a place has changed role, when the last 4 weeks of visits behave unlike the ones before
(model.role_change). Nothing changes until it is answered. A change card is keyed by place and date, and once it is
answered or dismissed only what happened after that date can raise another.

Places are picked to spread the answers over the guessed types and the weekly groups. More are asked at first, until
FIRST_LABELS places are answered. A card is keyed by its place, so a dismissed one is not raised again.
"""
from __future__ import annotations

import json
from collections import Counter
from datetime import date, datetime, timedelta, timezone

from config import general
from config.editable import get_value
from database.review.queue import STATUS_OPEN
from database.review.registry import Kind, register
from database.review.sub_place_review import DOMAIN, _circle, _explanation, _generic_actions
from database.review.sub_place_scan import _close, _existing, _put
from ml.location.place_types import data, model

KIND = data.KIND
FIRST_LABELS = 30
CHANGES_PER_WEEK = 2          # change cards are rare; they do not use up the weekly cap on first questions
CHANGED = {"started_sleeping": "You have started sleeping there.", "stopped_sleeping": "You have stopped sleeping there.",
           "started_long_stays": "Your visits there have become long.",
           "stopped_long_stays": "Your visits there are no longer long."}
NAMES = {"sleep": "Sleep", "food": "Food and drink", "shopping": "Shopping", "transport": "Transport",
         "outdoors": "Outdoors and exercise", "culture": "Culture", "work": "Work", "social": "Seeing people",
         "other": "Something else"}
WHY = {"nights": "You have slept there.", "sub_place": "From your sub-place types there.",
       "map": "From what the map calls the spot.", "name": "From its name.",
       "payments": "From what you paid for there.", "model": "From how places you have answered for look."}
CONFIDENCE = ((0.8, "high"), (0.5, "medium"), (0.0, "low"))


def _places(conn) -> dict[int, dict]:
    return {r["id"]: {**dict(r), "radius_m": r["radius_m"] or general.LOCATION_CHANGE_RADIUS_M,
                      "name": (r["label"] or "").strip() or f"Place {r['id']}"}
            for r in conn.execute("SELECT id, label, latitude, longitude, radius_m FROM known_places "
                                  "WHERE deleted_at IS NULL AND merged_into IS NULL")}


def _payload(place: dict, row: dict, held: dict | None) -> dict:
    family, confidence, why = model.rule(row)
    if held and held["source"] == "model":
        family, confidence, why = held["family"], held["confidence"], "model"
    return {"known_place_id": place["id"], "name": place["name"], "latitude": place["latitude"],
            "longitude": place["longitude"], "radius_m": place["radius_m"], "stays": int(row["n_stays"]),
            "days": int(row["n_days"]), "typical_mins": round(float(row["med_mins"])), "nights": int(row["nights"]),
            "last": row["date"], "guess": family, "confidence": round(float(confidence), 3), "why": why}


def _title(p: dict) -> str:
    return f"Has {p['name']} changed?" if p.get("change") else f"What is {p['name']} to you?"


def _changed_places(conn, now: datetime, places: dict, queued: list[dict]) -> dict[int, dict]:
    """The card payload of each place that has changed. An open card is held to the change it was raised with."""
    live, answered, visits = data.survivors(conn), data.labels(conn), data.visit_days(conn, now)
    recent_from = (now - timedelta(days=model.RECENT_DAYS)).strftime("%Y-%m-%d")
    open_cards, asked = {}, set()
    since_last = {place: made[-1]["since"] for place, made in data.changes(conn).items()}
    for item in queued:
        place = live.get(item["payload"]["known_place_id"])
        change = item["payload"].get("change")
        if item["status"] == STATUS_OPEN:
            if change:
                open_cards[place] = change
            else:
                asked.add(place)            # still being asked what it is at all
        elif change and item["resolved_by"] != "auto":
            since_last[place] = max(since_last.get(place, ""), change["since"])

    out = {}
    for place, days in visits.items():
        if place not in places or place in asked:
            continue
        start, held = since_last.get(place, ""), open_cards.get(place)
        days = [d for d in days if d[0] >= start]
        if held:
            what, since = held["what"], held["since"]
            if not model.still_changed(days, what, since):
                continue
        else:
            found = model.role_change(days, recent_from)
            if not found:
                continue
            what, since = found
        was = answered.get(place) or (held or {}).get("was")
        if not was:
            earlier = data.evidence(conn, now, {place: (start, since)}, only=True)
            was = model.rule(earlier[0])[0] if earlier else ""
        if not was or not model.changes_role(what, was):
            continue
        row = data.evidence(conn, now, {place: (since, "")}, only=True)[0]
        guess = model.change_guess(what, days, since, row["pay_family"])
        guess = guess if guess != was else ""
        p = places[place]
        out[place] = {"known_place_id": place, "name": p["name"], "latitude": p["latitude"], "longitude": p["longitude"],
                      "radius_m": p["radius_m"], "stays": int(row["n_stays"]), "days": int(row["n_days"]),
                      "typical_mins": round(float(row["med_mins"])), "nights": int(row["nights"]), "last": row["date"],
                      "guess": guess, "change": {"what": what, "was": was, "since": since}}
    return out


def _change_cards(conn, now: datetime, places: dict, queued: list[dict], cap: int) -> tuple[int, int, set]:
    """Refresh or close the open change cards and raise new ones. Returns (raised, closed, places with an open one)."""
    found = _changed_places(conn, now, places, queued)
    existing = {i["ref_key"]: i for i in queued if i["payload"].get("change")}
    gone, open_places = [], set()
    for ref, item in existing.items():
        if item["status"] != STATUS_OPEN:
            continue
        place = item["payload"]["known_place_id"]
        if place in found:
            _put(conn, KIND, ref, _title(found[place]), found[place], item)
            open_places.add(place)
        else:
            gone.append(item["id"])
    closed = _close(conn, gone, "no longer applies")

    week_ago = (now - timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%SZ")
    recent = conn.execute("SELECT COUNT(*) FROM review_queue WHERE domain = ? AND kind = ? AND ref_key LIKE '%:%' "
                          "AND created_at >= ?", (DOMAIN, KIND, week_ago)).fetchone()[0]
    room, raised = max(CHANGES_PER_WEEK - recent, 0) if cap > 0 else 0, 0
    for place, payload in sorted(found.items(), key=lambda f: (f[1]["change"]["since"], f[0])):
        if room <= 0 or place in open_places:
            continue
        ref = f"{place}:{payload['change']['since']}"
        raised += _put(conn, KIND, ref, _title(payload), payload, existing.get(ref))
        open_places.add(place)
        room -= 1
    return raised, closed, open_places


def choose(candidates: list[dict], asked: list[dict], groups: dict, room: int) -> list[dict]:
    """Up to ``room`` places: visited twice or more first, then the guess and the group asked about least, then the most
    visited."""
    guesses = Counter(p.get("guess") for p in asked)
    seen = Counter(groups.get(p.get("known_place_id")) for p in asked)
    left, chosen = list(candidates), []
    while left and len(chosen) < room:
        best = min(left, key=lambda p: (p["stays"] < 2, guesses[p["guess"]] + seen[groups.get(p["known_place_id"])],
                                        -p["days"], -p["stays"], p["known_place_id"]))
        left.remove(best)
        chosen.append(best)
        guesses[best["guess"]] += 1
        seen[groups.get(best["known_place_id"])] += 1
    return chosen


def raise_cards(conn, now: datetime | None = None) -> dict:
    """Keep the open cards up to date and raise new ones within the weekly cap (0 raises none). Commits."""
    now = now or datetime.now(timezone.utc)
    everything = _existing(conn, KIND)
    places, answered, held = _places(conn), data.labels(conn), data.current(conn)
    cap = int(get_value("LOC_PLACE_TYPE_CARDS_PER_WEEK", 5))
    changed, changes_closed, changing = _change_cards(conn, now, places, everything, cap)
    queued = [i for i in everything if not i["payload"].get("change")]          # the first questions
    found = {p: _payload(places[p], row, held.get(p))
             for row in data.build(conn, now)["places"].to_dict("records")
             if (p := row["place"]) in places and p not in answered and p not in changing}
    gone, refs = [], set()
    for item in queued:
        refs.add(item["ref_key"])
        if item["status"] != STATUS_OPEN:
            continue
        place = item["payload"]["known_place_id"]
        if place in found:
            _put(conn, KIND, item["ref_key"], _title(found[place]), found[place], item)
        else:
            gone.append(item["id"])
    closed = _close(conn, gone, "no longer applies")

    if cap > 0 and len(answered) < FIRST_LABELS:
        cap = max(cap, int(get_value("LOC_PLACE_TYPE_CARDS_AT_FIRST", 10)))
    week_ago = (now - timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%SZ")
    recent = conn.execute("SELECT COUNT(*) FROM review_queue WHERE domain = ? AND kind = ? AND ref_key NOT LIKE '%:%' "
                          "AND created_at >= ?",
                          (DOMAIN, KIND, week_ago)).fetchone()[0]
    grouping = data.latest_grouping(conn)
    raised = 0
    for payload in choose([p for p in found.values() if str(p["known_place_id"]) not in refs],
                          [i["payload"] for i in queued], grouping["groups"] if grouping else {}, max(cap - recent, 0)):
        raised += _put(conn, KIND, str(payload["known_place_id"]), _title(payload), payload, None)
    conn.commit()
    return {"raised": raised + changed, "closed": closed + changes_closed}


def _day(value: str) -> str:
    return date.fromisoformat(value).strftime("%-d %b %Y")


def _actions(guess: str) -> list[dict]:
    chips = [{"id": f"family_{value}", "label": NAMES[value], "chip": True, "highlight": value == guess,
              "reversible": True, "needs": [], "defaults": {}, "consequence": ""} for value in model.ANSWERS]
    return chips + _generic_actions(["not_a_place", "other"])


def explain(conn, item: dict) -> dict:
    if item["status"] != STATUS_OPEN and item.get("explanation"):
        return item["explanation"]
    p = item["payload"]
    if p.get("change"):
        return _explain_change(p)
    rows = [["Visits", str(p["stays"])], ["Days", str(p["days"])], ["Typical stay", f"{p['typical_mins']} min"],
            ["Nights slept there", str(p["nights"])], ["Last there", _day(p["last"])]]
    guess = p.get("guess")
    if guess:
        suggestion = {"action": f"family_{guess}", "code": p["why"], "params": {}, "reason": WHY[p["why"]],
                      "confidence": next(word for floor, word in CONFIDENCE if p["confidence"] >= floor)}
    else:
        suggestion = {"action": None, "confidence": "low", "code": "no_clue", "params": {}, "reason": ""}
    headline = _title(p)
    reason = f"The guess is {NAMES[guess].lower()}." if guess else "Nothing says what this is yet."
    circle = _circle(p, p["name"])
    return _explanation(KIND, headline, reason, rows, _actions(guess), suggestion,
                        [{"label": "Open place", "to": f"/location/places?place={p['known_place_id']}"}],
                        {"circles": [circle], "points": []})


def _explain_change(p: dict) -> dict:
    change, guess = p["change"], p.get("guess")
    was, since = change["was"], _day(change["since"])
    rows = [["Counted as", NAMES[was]], ["Changed about", since], ["Visits since", str(p["stays"])],
            ["Days since", str(p["days"])], ["Typical stay since", f"{p['typical_mins']} min"],
            ["Nights slept there since", str(p["nights"])], ["Last there", _day(p["last"])]]
    actions = _actions(guess)
    for action in actions:
        if action["id"] == f"family_{was}":
            action["label"] = f"Still {NAMES[was].lower()}"
    reason = f"{CHANGED[change['what']]} Until about {since} it counted as {NAMES[was].lower()}."
    suggestion = ({"action": f"family_{guess}", "code": "change", "params": {}, "reason": CHANGED[change["what"]],
                   "confidence": "medium"} if guess else
                  {"action": None, "confidence": "low", "code": "no_clue", "params": {}, "reason": ""})
    return _explanation(KIND, _title(p), reason, rows, actions, suggestion,
                        [{"label": "Open place", "to": f"/location/places?place={p['known_place_id']}"}],
                        {"circles": [_circle(p, p["name"])], "points": []})


def apply(conn, item: dict, action: str, params: dict, ctx: dict) -> dict | None:
    value = action.removeprefix("family_")
    if value == action or value not in model.ANSWERS:
        return None
    place = data.survivors(conn).get(item["payload"]["known_place_id"])
    if place is None:
        raise ValueError("that place is no longer there")
    old = [r[0] for r in conn.execute(
        "SELECT id FROM ml_labels WHERE kind = ? AND entity_id = ? AND superseded_by IS NULL", (KIND, place))]
    held = data.current(conn).get(place)
    change, detail = item["payload"].get("change"), {"guess": item["payload"].get("guess")}
    moved = bool(change) and value != change["was"]
    if change:
        detail |= {"was": change["was"], "since": change["since"], "change": moved}
    label_id = conn.execute(
        "INSERT INTO ml_labels (kind, ref_key, entity_id, value, detail_json, source) VALUES (?, ?, ?, ?, ?, 'review')",
        (KIND, item["ref_key"], place, value, json.dumps(detail))).lastrowid
    conn.executemany("UPDATE ml_labels SET superseded_by = ? WHERE id = ?", [(label_id, i) for i in old])
    if moved:
        data.change_role(conn, place, held, change["was"], value, change["since"])
    else:
        data.set_family(conn, place, held, (value, 1.0, "label"))
    previous = [held["family"], held["confidence"], held["source"]] if held else None
    return {"close": ("resolved", NAMES[value]),
            "ledger": {"label_id": label_id, "superseded": old, "place_id": place, "previous": previous}}


def undo(conn, item: dict, action_row: dict) -> None:
    led = (action_row.get("after") or {}).get("ledger") or {}
    if "label_id" not in led:
        return
    # A label is never deleted: one that supersedes itself is withdrawn.
    conn.execute("UPDATE ml_labels SET superseded_by = id WHERE id = ?", (led["label_id"],))
    conn.executemany("UPDATE ml_labels SET superseded_by = NULL WHERE id = ?", [(i,) for i in led["superseded"]])
    previous = led["previous"]
    data.set_family(conn, led["place_id"], data.current(conn).get(led["place_id"]),
                    tuple(previous) if previous else None)


register(DOMAIN, KIND, Kind(explain=explain, apply=apply, undo=undo))
