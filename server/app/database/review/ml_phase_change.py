"""
database/review/ml_phase_change.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The location ``ml_phase_change`` kind: the trip phase rule (ml/features/phase.py) found a stretch to check.

One card per settled stretch, and one per finished moving stretch of MOVING_MIN_DAYS or more; transit days are not asked
about. The owner can confirm it or give it a name. A settled stretch can be called not a change, which turns its days
into ``moving``; a moving one can be called settled, which does the reverse. Each answer is a row in ``ml_labels``,
applied by rerunning the rule; Undo supersedes it. A card stays one card however the stretch's dates move: a settled one
is matched by overlapping dates at the same base and a moving one by covering half its days, not by its ref_key (the
start date when first raised).

The learned model (ml/location/phases) adds one card per type of day it found, to name it.
"""

import hashlib
import json
import math
from collections import Counter
from datetime import date, datetime, timedelta, timezone

from config.editable import get_value
from database.ml import trip_states
from database.review import service
from database.review.queue import table as queue
from database.review.registry import Kind, register
from ml.features import phase

KIND = phase.KIND
DOMAIN = "location"
VERSION = 1
NAME_MAX = 80
MOVING_MIN_DAYS = 3            # shorter moving runs are not asked about
VALUES = {"confirm": "confirmed", "rename": "named", "not_a_change": "not a change", "was_settled": "settled"}


def _stretches(conn, kind: str) -> list[dict]:
    """The rule's ``settled`` or ``moving`` stretches as they are now, oldest first. Stretches that are settled only
    because the owner said so are left out: they have been answered."""
    out = []
    for r in conn.execute("SELECT base_place_id, country_code, confirmed_at, detail_json FROM ml_segments "
                          "WHERE source = 'rule' AND label = ? ORDER BY start_ts", (kind,)).fetchall():
        detail = json.loads(r["detail_json"] or "{}")
        if "first" in detail and not detail.get("said_settled"):
            out.append({**detail, "phase": kind, "base_place_id": r["base_place_id"], "country_code": r["country_code"],
                        "confirmed_at": r["confirmed_at"]})
    return out


def _kind(payload: dict) -> str:
    return payload.get("phase") or "settled"


def _matcher(conn):
    """same(card payload, stretch): whether the card is about this stretch."""
    settled = phase.matcher(phase.day_rows(conn))

    def same(payload: dict, stretch: dict) -> bool:
        if _kind(payload) != stretch["phase"]:
            return False
        if stretch["phase"] == "moving":
            return phase.covers(payload, stretch["first"], stretch["last"])
        return settled(payload, stretch)
    return same


def _day(value: str) -> str:
    return date.fromisoformat(value).strftime("%-d %b %Y")


def _country(conn, code: str | None) -> str:
    if not code:
        return "an unknown country"
    row = conn.execute("SELECT country FROM places WHERE country_code = ? AND country IS NOT NULL LIMIT 1", (code,)).fetchone()
    return row[0] if row else code.upper()


def _title(conn, s: dict) -> str:
    if s["phase"] == "moving":
        return f"Moving about in {_country(conn, s['country_code'])}, {_day(s['first'])} to {_day(s['last'])}"
    return f"Settled in {_country(conn, s['country_code'])} from {_day(s['first'])}"


def raise_cards(conn, now: datetime | None = None, cap: int | None = None) -> int:
    """Raise a card for each stretch that has none, settled ones first and newest first, within the weekly cap (or
    ``cap``). Commits."""
    now = now or datetime.now(timezone.utc)
    since = (now - timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%SZ")
    items = [dict(r) for r in conn.execute(
        "SELECT id, status, payload, created_at FROM review_queue WHERE domain = ? AND kind = ?", (DOMAIN, KIND))]
    cap = int(get_value("LOC_PHASE_CARDS_PER_WEEK", 3)) if cap is None else cap
    room = cap - sum(i["created_at"] >= since and json.loads(i["payload"]).get("phase") != "state" for i in items)
    raised, touched, same = 0, [], _matcher(conn)
    latest = conn.execute("SELECT MAX(date) FROM ml_day_facts").fetchone()[0]
    for stretch in [*reversed(_stretches(conn, "settled")), *reversed(_stretches(conn, "moving"))]:
        payload = {k: stretch[k] for k in ("first", "last", "country_code", "base_place_id")}
        moving = stretch["phase"] == "moving"
        if moving:
            payload["phase"] = "moving"
        known = [i for i in items if same(json.loads(i["payload"]), stretch)]
        if known:
            for item in (i for i in known if i["status"] == "open"):
                queue.refresh(item["id"], _title(conn, stretch), payload, conn)
                touched.append(item["id"])
            continue
        # A moving run that reaches the latest day may yet turn out to be the start of a settled one.
        if moving and (stretch["days"] < MOVING_MIN_DAYS or stretch["last"] >= latest or stretch["confirmed_at"]):
            continue
        if raised < room:
            ref = f"moving:{stretch['first']}" if moving else stretch["first"]
            item_id = queue.add(DOMAIN, KIND, ref, _title(conn, stretch), payload, conn=conn)
            if item_id:
                raised += 1
                touched.append(item_id)
    conn.commit()
    for item_id in touched:
        service.annotate(conn, item_id)
    return raised


def _current(conn, item: dict) -> dict | None:
    same = _matcher(conn)
    found = [s for s in _stretches(conn, _kind(item["payload"])) if same(item["payload"], s)]
    return max(found, key=lambda s: s.get("nights") or s["days"], default=None)


def _later() -> list[dict]:
    return [{"id": "snooze", "label": "Snooze", "reversible": True, "needs": ["until"], "defaults": {"until": "7d"},
             "untils": ["1d", "7d"], "consequence": "Hides it for a day or a week. It returns by itself."},
            {"id": "ask_later", "label": "Ask me later", "reversible": True, "needs": [], "defaults": {},
             "consequence": "Moves it to the bottom of the list without deciding."}]


def _explanation(headline, reason, cause, rows, actions, suggestion, kind: str = KIND) -> dict:
    ex = {"version": VERSION, "type": kind, "headline": headline, "reason": reason, "cause": cause,
          "evidence": {"table": {"columns": ["", ""], "rows": rows}, "diff": None, "more": {"api": {}, "manual": {}},
                       "truncated": 0},
          "context": {}, "account": None, "scope": {"source": "location", "currency": None},
          "actions": actions, "suggestion": suggestion, "severity": None, "group_key": f"{kind}|{cause['code']}",
          "links": [{"label": "View the timeline", "to": "/location/patterns"}]}
    ex["hash"] = _hash(ex)
    return ex


def _actions(stretch: dict | None) -> list[dict]:
    out = []
    if stretch:
        moving = stretch["phase"] == "moving"
        out += [{"id": "confirm", "label": "Yes, I was moving around" if moving else "Yes, I was settled",
                 "reversible": True, "needs": [], "defaults": {},
                 "consequence": "Marks the stretch as confirmed. Reversible."},
                {"id": "rename", "label": "Name this stretch", "reversible": True, "needs": ["name"], "defaults": {},
                 "consequence": "Confirms the stretch and shows it under your name for it. Reversible."},
                {"id": "was_settled", "label": "No, I was settled", "reversible": True, "needs": [], "defaults": {},
                 "consequence": "Treats these days as settled. Reversible."} if moving else
                {"id": "not_a_change", "label": "Not a change", "reversible": True, "needs": [], "defaults": {},
                 "consequence": "Treats these days as moving and does not ask about them again. Reversible."}]
    else:
        out.append({"id": "dismiss", "label": "Dismiss with a reason", "reversible": True, "needs": ["reason"],
                    "defaults": {}, "reasons": ["known_quirk", "other"], "consequence": "Closes this item. Reversible."})
    out += _later()
    return out


def _moving_view(conn, s: dict) -> tuple[str, str, list]:
    """Headline, reason and evidence rows for a moving stretch."""
    days = phase.day_rows(conn)
    inside = [(spot, r["base_place_id"]) for spot, r in zip(phase._spots(days), days)
              if s["first"] <= r["date"] <= s["last"] and spot is not None]
    nights = Counter(spot for spot, _ in inside)
    ids = sorted({place for _, place in inside if place is not None})
    names = [r[0] for r in conn.execute(
        f"SELECT label FROM known_places WHERE id IN ({','.join('?' * len(ids))}) AND label IS NOT NULL ORDER BY label",
        ids)]
    headline = (f"You look to have been moving about in {_country(conn, s['country_code'])} from {_day(s['first'])} "
                f"to {_day(s['last'])}.")
    reason = f"No one base reached {phase.SETTLED_NIGHTS} of {phase.WINDOW_NIGHTS} nights."
    rows = [["First day", _day(s["first"])], ["Last day", _day(s["last"])], ["Days", s["days"]],
            ["Different bases", len(nights)], ["Most nights at one", max(nights.values(), default=0)]]
    if names:
        rows.append(["Named bases", ", ".join(names)])
    return headline, reason, rows


def _hash(ex: dict) -> str:
    return hashlib.sha1(json.dumps({k: ex[k] for k in ("headline", "reason", "evidence", "actions", "suggestion", "links")},
                                   sort_keys=True, default=str).encode()).hexdigest()[:16]


def explain(conn, item: dict) -> dict:
    if item["status"] != "open" and item.get("explanation"):
        return item["explanation"]        # an answered card keeps what was asked, also once the answer removed it
    if _kind(item["payload"]) == "state":
        return _explain_state(conn, item)
    s = _current(conn, item)
    rows = []
    if s and s["phase"] == "moving":
        headline, reason, rows = _moving_view(conn, s)
        cause = {"code": "moving_stretch", "text": "Your overnight base kept changing."}
        suggestion = {"action": "confirm", "confidence": "medium", "code": "moving_stretch",
                      "reason": "The nights do not add up to a settled stretch.", "params": {}}
    elif s:
        country = _country(conn, s["country_code"])
        until = "now" if s["open"] else _day(s["last"])
        headline = f"You look settled in {country} from {_day(s['first'])} to {until}."
        reason = (f"You slept at the same base on at least {phase.SETTLED_NIGHTS} of {phase.WINDOW_NIGHTS} nights. "
                  "The stretch starts at the first night there.")
        place = conn.execute("SELECT label FROM known_places WHERE id = ?", (s["base_place_id"],)).fetchone()
        rows = [["Base", (place and place[0]) or "Unnamed place"], ["First night", _day(s["first"])],
                ["Last night", "Still going" if s["open"] else _day(s["last"])], ["Nights there", s["nights"]],
                ["Nights away in between", s["away_nights"]]]
        cause = {"code": "settled_stretch", "text": "Your overnight base has stayed the same."}
        suggestion = {"action": "confirm", "confidence": "medium", "code": "settled_stretch",
                      "reason": "The nights add up to a settled stretch.", "params": {}}
    else:
        headline = "This stretch is no longer there."
        reason = "Newer or corrected location data changed the days since the card was raised."
        cause = {"code": "gone", "text": "The stretch has gone."}
        suggestion = {"action": "dismiss", "confidence": "high", "code": "gone",
                      "reason": "There is nothing left to confirm.", "params": {"reason": "known_quirk"}}
    return _explanation(headline, reason, cause, rows, _actions(s), suggestion)


def apply(conn, item: dict, action: str, params: dict, ctx: dict) -> dict | None:
    if _kind(item["payload"]) == "state":
        return _apply_state(conn, item, action, params)
    moving = _kind(item["payload"]) == "moving"
    if action not in VALUES or action == ("not_a_change" if moving else "was_settled"):
        return None
    stretch = _current(conn, item)
    if stretch is None:
        raise ValueError("that stretch is no longer there")
    name = str(params.get("name") or "").strip()[:NAME_MAX]
    if action == "rename" and not name:
        raise ValueError("give the stretch a name")
    old = [r[0] for r in conn.execute(
        "SELECT id FROM ml_labels WHERE kind = ? AND ref_key = ? AND superseded_by IS NULL", (KIND, item["ref_key"]))]
    detail = {"first": stretch["first"], "last": stretch["last"], "name": name or None}
    if moving:
        detail["phase"] = "moving"
    label_id = conn.execute(
        "INSERT INTO ml_labels (kind, ref_key, entity_id, start_ts, end_ts, value, detail_json, source) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, 'review')",
        (KIND, item["ref_key"], stretch["base_place_id"], stretch["first"], stretch["last"], action,
         json.dumps(detail))).lastrowid
    conn.executemany("UPDATE ml_labels SET superseded_by = ? WHERE id = ?", [(label_id, i) for i in old])
    phase.write(conn)
    return {"close": ("resolved", name if action == "rename" else VALUES[action]),
            "ledger": {"table": "ml_labels", "label_id": label_id, "superseded": old}}


def undo(conn, item: dict, action_row: dict) -> None:
    led = (action_row.get("after") or {}).get("ledger") or {}
    if led.get("table") != "ml_labels":
        return
    # A label is never deleted: one that supersedes itself is withdrawn.
    conn.execute("UPDATE ml_labels SET superseded_by = id WHERE id = ?", (led["label_id"],))
    conn.executemany("UPDATE ml_labels SET superseded_by = NULL WHERE id = ?", [(i,) for i in led["superseded"]])
    if _kind(item["payload"]) == "state":
        trip_states.apply_answers(conn)
    else:
        phase.write(conn)


# ── the learned model's types of day (L12) ───────────────────────────────────
# One card per state the trip phase model found, to name it and say whether such days are settled or moving. A state keeps
# its number across retrains, so it is asked about once. These cards are outside the weekly cap: there are at most six.

STATE_MIN_DAYS = 3


def _state_title(s: dict) -> str:
    return f"A type of day the model found: {s['proposed']}"


def raise_state_cards(conn) -> int:
    """Raise a card for each active state that has none. Commits."""
    asked = {json.loads(r["payload"]).get("state") for r in conn.execute(
        "SELECT payload FROM review_queue WHERE domain = ? AND kind = ?", (DOMAIN, KIND))}
    touched = []
    for s in trip_states.states(conn):
        if s["active"] and s["n_days"] >= STATE_MIN_DAYS and s["state_id"] not in asked and not s["said_phase"]:
            item_id = queue.add(DOMAIN, KIND, f"state:{s['state_id']}", _state_title(s),
                                {"phase": "state", "state": s["state_id"]}, conn=conn)
            if item_id:
                touched.append(item_id)
    conn.commit()
    for item_id in touched:
        service.annotate(conn, item_id)
    return len(touched)


def _state(conn, item: dict) -> dict | None:
    return next((s for s in trip_states.states(conn) if s["state_id"] == item["payload"]["state"] and s["active"]), None)


def _state_rows(conn, s: dict) -> list:
    a = s["averages"]

    def row(label, key, show):
        return [label, "No data" if a.get(key) is None else show(a[key])]

    recent = [r[0] for r in conn.execute("SELECT date FROM ml_trip_days WHERE full_state = ? ORDER BY date DESC LIMIT 5",
                                         (s["state_id"],))]
    return [["Days", s["n_days"]], row("Hours away from base", "hours_away", lambda v: f"{v:.1f}"),
            row("Furthest from base", "max_km", lambda v: f"{v:.0f} km"),
            row("Days the base changed", "base_changed", lambda v: f"{v:.0%}"),
            row("Places visited", "places", lambda v: f"{v:.1f}"),
            row("First-time places", "first_places", lambda v: f"{v:.1f}"),
            row("New ground", "novelty", lambda v: f"{v:.0%}"),
            row("Spend against usual", "spend", lambda v: f"{math.exp(v):.1f} times"),
            row("Sleep", "sleep", lambda v: f"{v:.1f} hours"), row("Mood", "mood", lambda v: f"{v:+.2f}"),
            ["Latest such days", ", ".join(_day(d) for d in recent)]]


def _explain_state(conn, item: dict) -> dict:
    s = _state(conn, item)
    out = []
    if s:
        other = trip_states.OTHER[s["default_phase"]]
        headline = f"The model found a type of day it calls \"{s['proposed']}\"."
        reason = f"Its averages look like {s['default_phase']} days. Is that right, and what would you call them?"
        rows = _state_rows(conn, s)
        cause = {"code": "new_state", "text": "A type of day nobody has named yet."}
        suggestion = {"action": "confirm", "confidence": "low", "code": "new_state",
                      "reason": "The name and phase come from the averages alone.", "params": {}}
        out = [{"id": "confirm", "label": f"Yes, these are {s['default_phase']} days", "reversible": True, "needs": [],
                "defaults": {}, "consequence": "Keeps the name and counts these days as such. Reversible."},
               {"id": "rename", "label": f"Name them ({s['default_phase']})", "reversible": True, "needs": ["name"],
                "defaults": {}, "consequence": "Keeps the phase and shows these days under your name. Reversible."},
               {"id": "flip", "label": f"No, these are {other} days", "reversible": True, "needs": [], "defaults": {},
                "consequence": f"Counts these days as {other} in the comparison with the rule. Reversible."}]
    else:
        headline = "The model no longer finds this type of day."
        reason = "A newer training grouped the days differently."
        rows = []
        cause = {"code": "gone", "text": "The type of day has gone."}
        suggestion = {"action": "dismiss", "confidence": "high", "code": "gone",
                      "reason": "There is nothing left to name.", "params": {"reason": "known_quirk"}}
    return _explanation(headline, reason, cause, rows, out + _actions(None) if not s else out + _later(), suggestion)


def _apply_state(conn, item: dict, action: str, params: dict) -> dict | None:
    if action not in ("confirm", "rename", "flip"):
        return None
    s = _state(conn, item)
    if s is None:
        raise ValueError("that type of day is no longer there")
    name = str(params.get("name") or "").strip()[:NAME_MAX]
    if action == "rename" and not name:
        raise ValueError("give the days a name")
    is_ = trip_states.OTHER[s["default_phase"]] if action == "flip" else s["default_phase"]
    old = [r[0] for r in conn.execute(
        "SELECT id FROM ml_labels WHERE kind = ? AND ref_key = ? AND superseded_by IS NULL", (KIND, item["ref_key"]))]
    detail = {"phase": "state", "state": s["state_id"], "is": is_,
              "name": name or (None if action == "flip" else s["proposed"])}
    label_id = conn.execute(
        "INSERT INTO ml_labels (kind, ref_key, entity_id, value, detail_json, source) VALUES (?, ?, ?, ?, ?, 'review')",
        (KIND, item["ref_key"], s["state_id"], action, json.dumps(detail))).lastrowid
    conn.executemany("UPDATE ml_labels SET superseded_by = ? WHERE id = ?", [(label_id, i) for i in old])
    trip_states.apply_answers(conn)
    return {"close": ("resolved", name if action == "rename" else f"{is_} days"),
            "ledger": {"table": "ml_labels", "label_id": label_id, "superseded": old}}


register(DOMAIN, KIND, Kind(explain=explain, apply=apply, undo=undo))
