"""
database/review/ml_surprise_day.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The location ``ml_surprise_day`` kind: a day whose hours at and away from base were unlike what the routine model
expected (ml/location/routine/), in the top LOC_SURPRISE_TOP_SHARE of recent days of the same phase.

One card per date, at most LOC_SURPRISE_CARDS_PER_WEEK a week, for days in the last week. The answer says why the day was
unusual, or that it was not, and is a row in ``ml_labels``; Undo supersedes it. The labels are what show whether the
surprise score means anything.
"""

import hashlib
import json
from datetime import date, datetime, timedelta, timezone

from config.editable import get_value
from database.review import service
from database.review.queue import table as queue
from database.review.registry import Kind, register
from ml.core import evaluate, store as runs
from ml.features.common import Days, iso
from ml.location.routine import data, model

KIND = "ml_surprise_day"
DOMAIN = "location"
VERSION = 1
RECENT_DAYS = 7
REASONS = {"day_off": "Day off", "ill": "Ill", "visitors": "Visitors", "trip": "On a trip", "weather": "Weather",
           "other": "Something else", "nothing": "Nothing unusual"}


def _day(value: str) -> str:
    return date.fromisoformat(value).strftime("%a %-d %b %Y")


def _score(conn, day: str) -> tuple[float, float] | None:
    """(mean surprise, rank) of a scored and ranked day."""
    row = conn.execute("SELECT actual, surprise FROM ml_predictions WHERE model = ? AND key = ? AND ts_key = ?",
                       (data.NAME, data.DAY_KEY, day)).fetchone()
    return (row[0], row[1]) if row and row[1] is not None else None


def raise_cards(conn, now: datetime | None = None) -> int:
    """Raise a card for each recent surprising day that has none, the most surprising first, within the weekly cap.
    Commits."""
    now = now or datetime.now(timezone.utc)
    cap = int(get_value("LOC_SURPRISE_CARDS_PER_WEEK", 2))
    threshold = 1 - float(get_value("LOC_SURPRISE_TOP_SHARE", 0.05))
    since = date.fromisoformat(Days(conn).date_of(now.timestamp())) - timedelta(days=RECENT_DAYS)
    week_ago = iso((now - timedelta(days=7)).timestamp())
    asked = conn.execute("SELECT COUNT(*) FROM review_queue WHERE domain = ? AND kind = ? AND created_at >= ?",
                         (DOMAIN, KIND, week_ago)).fetchone()[0]
    found = conn.execute(
        "SELECT ts_key FROM ml_predictions WHERE model = ? AND key = ? AND surprise >= ? AND ts_key >= ? "
        "ORDER BY surprise DESC, actual DESC", (data.NAME, data.DAY_KEY, threshold - 1e-9, since.isoformat())).fetchall()
    raised = []
    for (day,) in found:
        if len(raised) >= cap - asked:
            break
        item_id = queue.add(DOMAIN, KIND, day, f"An unusual day: {_day(day)}", {"date": day}, conn=conn)
        if item_id:
            raised.append(item_id)
    conn.commit()
    for item_id in raised:
        service.annotate(conn, item_id)
    return len(raised)


def _actions() -> list[dict]:
    answers = [{"id": f"reason_{key}", "label": label, "reversible": True, "needs": [], "defaults": {},
                "consequence": "Records why the day was as it was. Reversible."} for key, label in REASONS.items()]
    return answers + [
        {"id": "snooze", "label": "Snooze", "reversible": True, "needs": ["until"], "defaults": {"until": "7d"},
         "untils": ["1d", "7d"], "consequence": "Hides it for a day or a week. It returns by itself."},
        {"id": "ask_later", "label": "Ask me later", "reversible": True, "needs": [], "defaults": {},
         "consequence": "Moves it to the bottom of the list without deciding."}]


def _evidence(conn, day: str) -> list[list]:
    use_simple = evaluate.fallback(runs.scored_pairs(conn, data.NAME, model.VERSION), model.score, "log_loss", False)[0]
    chances = data.served_hours(conn, day, use_simple)
    seen = {h: away for h, away in data.known_hours(conn, day).items() if h in chances}
    if not seen:
        return []
    odd = max(seen, key=lambda h: data.surprise_of(chances[h], seen[h]))
    what = "away" if seen[odd] else "at base"
    chance = chances[odd] if seen[odd] else 1 - chances[odd]
    return [["Hours away from base, 7am to 11pm", sum(seen.values())],
            ["Hours away your routine expected", round(sum(chances[h] for h in seen), 1)],
            ["Least expected hour", f"{odd:02d}:00, {what} (given {chance:.0%})"]]


def explain(conn, item: dict) -> dict:
    if item["status"] != "open" and item.get("explanation"):
        return item["explanation"]        # an answered card keeps what was asked
    day = item["payload"]["date"]
    found = _score(conn, day)
    rows = _evidence(conn, day)
    if found:
        rows.append(["More surprising than", f"{found[1]:.0%} of recent days like it"])
    ex = {"version": VERSION, "type": KIND, "headline": f"What was different about {_day(day)}?",
          "reason": "The hours you were at and away from base were unlike your routine.",
          "cause": {"code": "surprising_day", "text": "The day did not follow your recent pattern."},
          "evidence": {"table": {"columns": ["", ""], "rows": rows}, "diff": None, "more": {"api": {}, "manual": {}},
                       "truncated": 0},
          "context": {}, "account": None, "scope": {"source": "location", "currency": None},
          "actions": _actions(),
          "suggestion": {"action": None, "confidence": "low", "code": "surprising_day", "reason": "", "params": {}},
          "severity": None, "group_key": f"{KIND}|surprising_day",
          "links": [{"label": "View the timeline", "to": "/location/patterns"}]}
    ex["hash"] = hashlib.sha1(json.dumps({k: ex[k] for k in ("headline", "reason", "evidence", "actions")},
                                         sort_keys=True, default=str).encode()).hexdigest()[:16]
    return ex


def apply(conn, item: dict, action: str, params: dict, ctx: dict) -> dict | None:
    value = action.removeprefix("reason_")
    if value == action or value not in REASONS:
        return None
    day = item["payload"]["date"]
    found = _score(conn, day)
    old = [r[0] for r in conn.execute(
        "SELECT id FROM ml_labels WHERE kind = ? AND ref_key = ? AND superseded_by IS NULL", (KIND, item["ref_key"]))]
    label_id = conn.execute(
        "INSERT INTO ml_labels (kind, ref_key, start_ts, end_ts, value, detail_json, source) "
        "VALUES (?, ?, ?, ?, ?, ?, 'review')",
        (KIND, item["ref_key"], day, day, value,
         json.dumps({"surprise": found[0], "rank": found[1]} if found else {}))).lastrowid
    conn.executemany("UPDATE ml_labels SET superseded_by = ? WHERE id = ?", [(label_id, i) for i in old])
    return {"close": ("resolved", REASONS[value]),
            "ledger": {"table": "ml_labels", "label_id": label_id, "superseded": old}}


def undo(conn, item: dict, action_row: dict) -> None:
    led = (action_row.get("after") or {}).get("ledger") or {}
    if led.get("table") != "ml_labels":
        return
    # A label is never deleted: one that supersedes itself is withdrawn.
    conn.execute("UPDATE ml_labels SET superseded_by = id WHERE id = ?", (led["label_id"],))
    conn.executemany("UPDATE ml_labels SET superseded_by = NULL WHERE id = ?", [(i,) for i in led["superseded"]])


register(DOMAIN, KIND, Kind(explain=explain, apply=apply, undo=undo))
