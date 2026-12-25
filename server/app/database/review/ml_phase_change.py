"""
database/review/ml_phase_change.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The location ``ml_phase_change`` kind: the trip phase rule (ml/features/phase.py) found a settled stretch.

One card per settled stretch; moving and transit days are not asked about. The owner can confirm it, give it a name, or
say it was not a change, which turns those days back into ``moving``. Each answer is a row in ``ml_labels``, applied by
rerunning the rule; Undo supersedes it. A card stays one card however the stretch's dates move: it is matched to a
stretch by overlapping dates, not by its ref_key (the start date when first raised).
"""

import hashlib
import json
from datetime import date, datetime, timedelta, timezone

from config.editable import get_value
from database.review import service
from database.review.queue import table as queue
from database.review.registry import Kind, register
from ml.features import phase

KIND = phase.KIND
DOMAIN = "location"
VERSION = 1
NAME_MAX = 80
VALUES = {"confirm": "confirmed", "rename": "named", "not_a_change": "not a change"}


def _settled(conn) -> list[dict]:
    """The rule's settled stretches as they are now, oldest first."""
    out = []
    for r in conn.execute("SELECT id, label, base_place_id, country_code, detail_json FROM ml_segments "
                          "WHERE source = 'rule' AND label = 'settled' ORDER BY start_ts").fetchall():
        detail = json.loads(r["detail_json"] or "{}")
        if "nights" in detail:
            out.append({**detail, "base_place_id": r["base_place_id"], "country_code": r["country_code"]})
    return out


def _overlaps(a: dict, b: dict) -> bool:
    return a["first"] <= b["last"] and b["first"] <= a["last"]


def _day(value: str) -> str:
    return date.fromisoformat(value).strftime("%-d %b %Y")


def _country(conn, code: str | None) -> str:
    if not code:
        return "an unknown country"
    row = conn.execute("SELECT country FROM places WHERE country_code = ? AND country IS NOT NULL LIMIT 1", (code,)).fetchone()
    return row[0] if row else code.upper()


def _title(conn, s: dict) -> str:
    return f"Settled in {_country(conn, s['country_code'])} from {_day(s['first'])}"


def raise_cards(conn, now: datetime | None = None) -> int:
    """Raise a card for each settled stretch that has none, newest first, within the weekly cap. Commits."""
    now = now or datetime.now(timezone.utc)
    since = (now - timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%SZ")
    items = [dict(r) for r in conn.execute(
        "SELECT id, status, payload, created_at FROM review_queue WHERE domain = ? AND kind = ?", (DOMAIN, KIND))]
    room = int(get_value("LOC_PHASE_CARDS_PER_WEEK", 3)) - sum(i["created_at"] >= since for i in items)
    raised, touched = 0, []
    for stretch in reversed(_settled(conn)):
        payload = {k: stretch[k] for k in ("first", "last", "country_code", "base_place_id")}
        known = [i for i in items if _overlaps(json.loads(i["payload"]), payload)]
        if known:
            for item in (i for i in known if i["status"] == "open"):
                queue.refresh(item["id"], _title(conn, stretch), payload, conn)
                touched.append(item["id"])
        elif raised < room:
            item_id = queue.add(DOMAIN, KIND, stretch["first"], _title(conn, stretch), payload, conn=conn)
            if item_id:
                raised += 1
                touched.append(item_id)
    conn.commit()
    for item_id in touched:
        service.annotate(conn, item_id)
    return raised


def _current(conn, item: dict) -> dict | None:
    found = [s for s in _settled(conn) if _overlaps(item["payload"], s)]
    return max(found, key=lambda s: s["nights"], default=None)


def _actions(stretch: dict | None) -> list[dict]:
    out = []
    if stretch:
        out += [{"id": "confirm", "label": "Yes, I was settled", "reversible": True, "needs": [], "defaults": {},
                 "consequence": "Marks the stretch as confirmed. Reversible."},
                {"id": "rename", "label": "Name this stretch", "reversible": True, "needs": ["name"], "defaults": {},
                 "consequence": "Confirms the stretch and shows it under your name for it. Reversible."},
                {"id": "not_a_change", "label": "Not a change", "reversible": True, "needs": [], "defaults": {},
                 "consequence": "Treats these days as moving and does not ask about them again. Reversible."}]
    else:
        out.append({"id": "dismiss", "label": "Dismiss with a reason", "reversible": True, "needs": ["reason"],
                    "defaults": {}, "reasons": ["known_quirk", "other"], "consequence": "Closes this item. Reversible."})
    out += [{"id": "snooze", "label": "Snooze", "reversible": True, "needs": ["until"], "defaults": {"until": "7d"},
             "untils": ["1d", "7d"], "consequence": "Hides it for a day or a week. It returns by itself."},
            {"id": "ask_later", "label": "Ask me later", "reversible": True, "needs": [], "defaults": {},
             "consequence": "Moves it to the bottom of the list without deciding."}]
    return out


def _hash(ex: dict) -> str:
    return hashlib.sha1(json.dumps({k: ex[k] for k in ("headline", "reason", "evidence", "actions", "suggestion", "links")},
                                   sort_keys=True, default=str).encode()).hexdigest()[:16]


def explain(conn, item: dict) -> dict:
    if item["status"] != "open" and item.get("explanation"):
        return item["explanation"]        # an answered card keeps what was asked, also once "not a change" removed it
    s = _current(conn, item)
    rows = []
    if s:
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
        headline = "This settled stretch is no longer there."
        reason = "Newer or corrected location data changed the days since the card was raised."
        cause = {"code": "gone", "text": "The stretch has gone."}
        suggestion = {"action": "dismiss", "confidence": "high", "code": "gone",
                      "reason": "There is nothing left to confirm.", "params": {"reason": "known_quirk"}}
    ex = {"version": VERSION, "type": KIND, "headline": headline, "reason": reason, "cause": cause,
          "evidence": {"table": {"columns": ["", ""], "rows": rows}, "diff": None, "more": {"api": {}, "manual": {}},
                       "truncated": 0},
          "context": {}, "account": None, "scope": {"source": "location", "currency": None},
          "actions": _actions(s), "suggestion": suggestion, "severity": None, "group_key": f"{KIND}|{cause['code']}",
          "links": [{"label": "View the timeline", "to": "/location/patterns"}]}
    ex["hash"] = _hash(ex)
    return ex


def apply(conn, item: dict, action: str, params: dict, ctx: dict) -> dict | None:
    if action not in VALUES:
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
    phase.write(conn)


register(DOMAIN, KIND, Kind(explain=explain, apply=apply, undo=undo))
