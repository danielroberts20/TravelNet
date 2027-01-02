"""
database/review/ml_stretch_purpose.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The location ``ml_stretch_purpose`` kind: was a settled stretch spent working or exploring (ml/features/purpose.py)?

One card per settled stretch of MIN_STRETCH_DAYS or more. The answer is a row in ``ml_labels``, applied by rerunning the
phase rule, which writes it on the stretch; Undo supersedes it. As with the phase cards, a card stays one card while
the stretch's dates move: it is matched by overlapping dates at the same base.
"""

import json
from datetime import datetime, timedelta, timezone

from config.editable import get_value
from database.review import service
from database.review.ml_phase_change import _country, _day, _explanation, _later
from database.review.queue import table as queue
from database.review.registry import Kind, register
from ml.features import phase, purpose

KIND = purpose.KIND
DOMAIN = "location"
MIN_STRETCH_DAYS = 14          # long enough for a pay day and a working week to show
VALUES = ("working", "exploring")


def _stretches(conn) -> list[dict]:
    """The rule's settled stretches as they are now, oldest first."""
    out = []
    for r in conn.execute("SELECT base_place_id, country_code, detail_json FROM ml_segments "
                          "WHERE source = 'rule' AND label = 'settled' ORDER BY start_ts").fetchall():
        detail = json.loads(r["detail_json"] or "{}")
        if "purpose" in detail:
            out.append({**detail, "base_place_id": r["base_place_id"], "country_code": r["country_code"]})
    return out


def _title(conn, s: dict) -> str:
    return f"Working or exploring? {_country(conn, s['country_code'])} from {_day(s['first'])}"


def raise_cards(conn, now: datetime | None = None, cap: int | None = None) -> int:
    """Raise a card for each long enough settled stretch that has none, newest first, within the weekly cap. Commits."""
    now = now or datetime.now(timezone.utc)
    since = (now - timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%SZ")
    items = [dict(r) for r in conn.execute(
        "SELECT id, status, payload, created_at FROM review_queue WHERE domain = ? AND kind = ?", (DOMAIN, KIND))]
    cap = int(get_value("LOC_PURPOSE_CARDS_PER_WEEK", 2)) if cap is None else cap
    room = cap - sum(i["created_at"] >= since for i in items)
    same = phase.matcher(phase.day_rows(conn))
    raised, touched = 0, []
    for stretch in reversed(_stretches(conn)):
        payload = {k: stretch[k] for k in ("first", "last", "country_code", "base_place_id")}
        known = [i for i in items if same(json.loads(i["payload"]), stretch)]
        if known:
            for item in (i for i in known if i["status"] == "open"):
                queue.refresh(item["id"], _title(conn, stretch), payload, conn)
                touched.append(item["id"])
        elif stretch["days"] >= MIN_STRETCH_DAYS and raised < room:
            item_id = queue.add(DOMAIN, KIND, stretch["first"], _title(conn, stretch), payload, conn=conn)
            if item_id:
                raised += 1
                touched.append(item_id)
    conn.commit()
    for item_id in touched:
        service.annotate(conn, item_id)
    return raised


def _current(conn, item: dict) -> dict | None:
    same = phase.matcher(phase.day_rows(conn))
    found = [s for s in _stretches(conn) if same(item["payload"], s)]
    return max(found, key=lambda s: s["days"], default=None)


def _place(conn, place_id: int | None) -> str:
    row = conn.execute("SELECT label FROM known_places WHERE id = ?", (place_id,)).fetchone()
    return (row and row[0]) or "an unnamed place"


def explain(conn, item: dict) -> dict:
    if item["status"] != "open" and item.get("explanation"):
        return item["explanation"]
    s = _current(conn, item)
    if s is None:
        cause = {"code": "gone", "text": "The stretch has gone."}
        return _explanation(
            "This stretch is no longer there.", "Newer or corrected location data changed the days since the card was raised.",
            cause, [], [{"id": "dismiss", "label": "Dismiss with a reason", "reversible": True, "needs": ["reason"],
                         "defaults": {}, "reasons": ["known_quirk", "other"],
                         "consequence": "Closes this item. Reversible."}] + _later(),
            {"action": "dismiss", "confidence": "high", "code": "gone", "reason": "There is nothing left to answer.",
             "params": {"reason": "known_quirk"}}, KIND)
    found = purpose.read(conn, s["first"], s["last"], s["base_place_id"])
    why = []
    if found["pay"]:
        why.append(f"pay arrived {found['pay']} time{'' if found['pay'] == 1 else 's'}")
    if found["work_days"]:
        why.append(f"you had {found['work_days']} long weekdays at {_place(conn, found['work_place_id'])}")
    reason = (f"In these dates {' and '.join(why)}." if why else
              "No pay arrived in these dates, and no one place away from your base had a working week.")
    until = "now" if s["open"] else _day(s["last"])
    rows = [["First day", _day(s["first"])], ["Last day", "Still going" if s["open"] else _day(s["last"])],
            ["Pay received", found["pay"]],
            ["Regular weekdays elsewhere",
             f"{found['work_days']} at {_place(conn, found['work_place_id'])}" if found["work_days"] else "None"]]
    actions = [{"id": v, "label": label, "reversible": True, "needs": [], "defaults": {},
                "consequence": f"Records the stretch as {v}. Reversible."}
               for v, label in (("working", "I was working"), ("exploring", "I was exploring"))] + _later()
    return _explanation(
        f"You look to have been {found['purpose']} in {_country(conn, s['country_code'])} from {_day(s['first'])} to {until}.",
        reason, {"code": found["purpose"], "text": "Pay and where your weekdays went."}, rows, actions,
        {"action": found["purpose"], "confidence": "medium", "code": found["purpose"], "reason": reason, "params": {}},
        KIND)


def apply(conn, item: dict, action: str, params: dict, ctx: dict) -> dict | None:
    if action not in VALUES:
        return None
    stretch = _current(conn, item)
    if stretch is None:
        raise ValueError("that stretch is no longer there")
    old = [r[0] for r in conn.execute(
        "SELECT id FROM ml_labels WHERE kind = ? AND ref_key = ? AND superseded_by IS NULL", (KIND, item["ref_key"]))]
    label_id = conn.execute(
        "INSERT INTO ml_labels (kind, ref_key, entity_id, start_ts, end_ts, value, detail_json, source) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, 'review')",
        (KIND, item["ref_key"], stretch["base_place_id"], stretch["first"], stretch["last"], action,
         json.dumps({"first": stretch["first"], "last": stretch["last"]}))).lastrowid
    conn.executemany("UPDATE ml_labels SET superseded_by = ? WHERE id = ?", [(label_id, i) for i in old])
    phase.write(conn)
    return {"close": ("resolved", action), "ledger": {"table": "ml_labels", "label_id": label_id, "superseded": old}}


def undo(conn, item: dict, action_row: dict) -> None:
    led = (action_row.get("after") or {}).get("ledger") or {}
    if led.get("table") != "ml_labels":
        return
    # A label is never deleted: one that supersedes itself is withdrawn.
    conn.execute("UPDATE ml_labels SET superseded_by = id WHERE id = ?", (led["label_id"],))
    conn.executemany("UPDATE ml_labels SET superseded_by = NULL WHERE id = ?", [(i,) for i in led["superseded"]])
    phase.write(conn)


register(DOMAIN, KIND, Kind(explain=explain, apply=apply, undo=undo))
