"""
database/review/low_sleep.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The health ``low_sleep`` kind: was a short night really short, or did the watch stop recording it?

A card is raised for a night (the local date it ends on) when the asleep time of all its sessions adds up to less than
``SHORT_HOURS``, or when the watch recorded nothing for ``SILENT_MIN`` after the longest session ended. The answers are
stored in ``ml_labels`` (see database/health/sleep/labels.py), with the signals seen at the time, so a model can later be
trained on them. Silence alone cannot tell a dead watch from one that was taken off, so it only pre-selects an answer.
No answer changes a sleep record.
"""

import hashlib
import json
from datetime import datetime, timedelta, timezone

from database.health.sleep import labels
from database.review.queue import table as queue
from database.review.registry import Kind, register

KIND = labels.KIND
DOMAIN = "health"
VERSION = 1

SHORT_HOURS = 5.0           # asleep time under this raises a card
SILENT_MIN = 60             # no watch reading for this long after the sleep record ends
SKEW_MIN = 2                # readings this close to the end belong to the night itself
SESSION_GAP_H = 3           # a longer break starts another sleep session
SETTLE_H = 2                # leave a night this long, so a sleep still being synced is not asked about
MAX_NEW = 50                # per scan, newest first

ANSWERS = {
    "watch_died": ("Watch died mid-sleep", "The night's sleep figures are treated as missing. Bedtime is kept. Reversible."),
    "watch_off": ("Watch was taken off", "The night's sleep figures are treated as missing. Bedtime is kept. Reversible."),
    "real_short": ("I really slept that little", "The figures stay and count as normal. Reversible."),
}


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse(ts: str) -> datetime:
    dt = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _exists(conn, name: str) -> bool:
    return conn.execute("SELECT 1 FROM sqlite_master WHERE name = ?", (name,)).fetchone() is not None


def _asleep_hours(spans: list[tuple[datetime, datetime]]) -> float:
    """Time covered by the spans, counting an overlap once."""
    total, reached = 0.0, None
    for start, end in sorted(spans):
        begin = start if reached is None or start > reached else reached
        if end > begin:
            total += (end - begin).total_seconds()
        reached = end if reached is None else max(reached, end)
    return total / 3600


def nights(conn, since: str | None = None) -> dict[str, dict]:
    """Every night with a sleep record that ends on or after ``since`` (UTC): {local date: facts}."""
    from ml.features.common import Days

    where, args = ("WHERE end_ts >= ?", (since,)) if since else ("", ())
    sessions: list[dict] = []
    for r in conn.execute(f"SELECT start_ts, end_ts, stage FROM health_sleep {where} ORDER BY start_ts, end_ts", args):
        start, end = _parse(r["start_ts"]), _parse(r["end_ts"])
        if not sessions or start - sessions[-1]["end"] > timedelta(hours=SESSION_GAP_H):
            sessions.append({"start": start, "end": end, "asleep": []})
        sessions[-1]["end"] = max(sessions[-1]["end"], end)
        if r["stage"] not in ("Awake", "In Bed"):
            sessions[-1]["asleep"].append((start, end))
    days = Days(conn)
    found: dict[str, list[dict]] = {}
    for s in sessions:
        if s["asleep"]:
            found.setdefault(days.date_of(s["end"].timestamp()), []).append(s)
    out = {}
    for night, group in found.items():
        longest = max(group, key=lambda s: _asleep_hours(s["asleep"]))
        out[night] = {"night": night, "hours": sum(_asleep_hours(s["asleep"]) for s in group), "sessions": len(group),
                      "start": longest["start"], "end": longest["end"], "last_end": max(s["end"] for s in group),
                      "timezone": days.ctx(night)["timezone"]}
    return out


def _next_watch_reading(conn, after: datetime) -> datetime | None:
    found = []
    for name in ("health_heart_rate", "health_quantity"):
        if _exists(conn, name):
            ts = conn.execute(f"SELECT MIN(timestamp) FROM {name} WHERE timestamp > ? AND source LIKE '%Watch%'",
                              (_iso(after),)).fetchone()[0]
            if ts:
                found.append(_parse(ts))
    return min(found) if found else None


def _synced_past(conn, when: datetime) -> bool:
    """True when some health reading, from any device, is later than ``when``: a silence before it is not a sync lag."""
    return any(_exists(conn, name) and conn.execute(f"SELECT 1 FROM {name} WHERE timestamp > ? LIMIT 1", (_iso(when),)).fetchone()
               for name in ("health_heart_rate", "health_quantity"))


def silence(conn, end: datetime) -> tuple[bool, int | None]:
    """(was the watch silent after ``end``, minutes until its next reading or None when there has been none)."""
    nxt = _next_watch_reading(conn, end + timedelta(minutes=SKEW_MIN))
    minutes = round((nxt - end).total_seconds() / 60) if nxt else None
    if minutes is not None:
        return minutes >= SILENT_MIN, minutes
    return _synced_past(conn, end + timedelta(minutes=SILENT_MIN)), None


def _battery_before(conn, start: datetime) -> float | None:
    """The watch's last battery level in the four hours before the session began, when the app reported one."""
    if not _exists(conn, "device_battery_samples"):
        return None
    row = conn.execute("SELECT level FROM device_battery_samples WHERE device_kind = 'watch' AND recorded_at >= ? "
                       "AND recorded_at <= ? ORDER BY recorded_at DESC LIMIT 1",
                       (_iso(start - timedelta(hours=4)), _iso(start))).fetchone()
    return row[0] if row else None


def _day(value: str) -> str:
    return datetime.fromisoformat(value).strftime("%a %-d %b %Y")


def scan(conn, now: datetime | None = None, days: int | None = None) -> dict:
    """Raise a card for each night that looks short or cut off and has none. ``days`` limits how far back it looks
    (all history by default: a night is only ever raised once)."""
    if not _exists(conn, "health_sleep"):
        return {"raised": 0}
    now = now or datetime.now(timezone.utc)
    since = _iso(now - timedelta(days=days)) if days else None
    raised = 0
    for night, facts in sorted(nights(conn, since).items(), reverse=True):
        if raised >= MAX_NEW:
            break
        if facts["last_end"] > now - timedelta(hours=SETTLE_H):
            continue
        short = facts["hours"] < SHORT_HOURS
        if not short and not silence(conn, facts["end"])[0]:
            continue
        title = (f"Short night: {_day(night)} ({facts['hours']:.1f} h asleep)" if short
                 else f"Sleep may be cut off: {_day(night)}")
        item = queue.add(DOMAIN, KIND, night, title, {"night": night}, conn=conn)
        if item is None:
            continue
        raised += 1
        _explain(conn, item)
    return {"raised": raised}


def _explain(conn, item_id: int) -> None:
    try:
        from database.review import service
        service.annotate(conn, item_id)
    except Exception:           # it is explained the first time it is opened instead
        import logging
        logging.getLogger(__name__).warning("Could not explain review item %s", item_id, exc_info=True)


def _actions(gone: bool) -> list[dict]:
    out = [{"id": key, "label": label, "reversible": True, "needs": [], "defaults": {}, "consequence": text}
           for key, (label, text) in ANSWERS.items()]
    if gone:
        out.append({"id": "dismiss", "label": "Dismiss with a reason", "reversible": True, "needs": ["reason"],
                    "defaults": {}, "reasons": ["known_quirk", "other"], "consequence": "Closes this card. Reversible."})
    return out + [
        {"id": "snooze", "label": "Snooze", "reversible": True, "needs": ["until"], "defaults": {"until": "7d"},
         "untils": ["1d", "7d"], "consequence": "Hides it for a day or a week. It returns by itself."},
        {"id": "ask_later", "label": "Ask me later", "reversible": True, "needs": [], "defaults": {},
         "consequence": "Moves it to the bottom of the list without deciding."}]


def _facts(conn, night: str) -> dict | None:
    """One night's facts, reading only the records around it."""
    since = _iso(datetime.fromisoformat(night).replace(tzinfo=timezone.utc) - timedelta(days=3))
    facts = nights(conn, since).get(night)
    if facts:
        facts["silent"], facts["silent_min"] = silence(conn, facts["end"])
        facts["battery"] = _battery_before(conn, facts["start"])
    return facts


def _clock(dt: datetime, tz_name: str) -> str:
    from zoneinfo import ZoneInfo
    return dt.astimezone(ZoneInfo(tz_name)).strftime("%H:%M")


def explain(conn, item: dict) -> dict:
    if item["status"] != "open" and item.get("explanation"):
        return item["explanation"]        # an answered card keeps what was asked
    night = item["payload"]["night"]
    facts = _facts(conn, night)
    rows, silent = [], False
    if facts:
        silent = facts["silent"]
        rows = [["Asleep", f"{facts['hours']:.1f} h"],
                ["Longest sleep", f"{_clock(facts['start'], facts['timezone'])} to {_clock(facts['end'], facts['timezone'])}"]]
        if facts["sessions"] > 1:
            rows.append(["Sleep sessions", facts["sessions"]])
        if facts["silent_min"] is not None:
            gap = facts["silent_min"]
            rows.append(["Next watch reading", f"{gap // 60} h {gap % 60} min later" if gap >= 60 else f"{gap} min later"])
        else:
            rows.append(["Next watch reading", "none since"])
        if facts["battery"] is not None:
            rows.append(["Watch battery before sleep", f"{facts['battery']:.0%}"])
    gone = not facts or (facts["hours"] >= SHORT_HOURS and not silent)
    if gone:
        code, reason = "gone", "The records changed since this was raised: the night no longer looks short or cut off."
        suggestion = {"action": "dismiss", "confidence": "medium", "code": code, "reason": reason,
                      "params": {"reason": "known_quirk"}}
    elif silent:
        code, reason = "watch_silent", "The watch recorded nothing for an hour or more after the sleep record ended."
        suggestion = {"action": "watch_died", "confidence": "medium", "code": code,
                      "reason": "The watch went quiet right after. It may have died, or you took it off.", "params": {}}
    else:
        code, reason = "short_night", "The watch kept recording after you woke, so it was probably still working."
        suggestion = {"action": None, "confidence": "low", "code": code, "reason": "", "params": {}}
    ex = {"version": VERSION, "type": KIND, "headline": f"Did the watch record all of your sleep on {_day(night)}?",
          "reason": reason, "cause": {"code": code, "text": reason},
          "evidence": {"table": {"columns": ["", ""], "rows": rows}, "diff": None, "more": {"api": {}, "manual": {}},
                       "truncated": 0},
          "context": {}, "account": None, "scope": {"source": "health", "currency": None},
          "actions": _actions(gone), "suggestion": suggestion, "severity": None, "group_key": f"{KIND}|{code}"}
    ex["hash"] = hashlib.sha1(json.dumps({k: ex[k] for k in ("headline", "reason", "evidence", "actions", "suggestion")},
                                         sort_keys=True, default=str).encode()).hexdigest()[:16]
    return ex


def apply(conn, item: dict, action: str, params: dict, ctx: dict) -> dict | None:
    if action not in ANSWERS:
        return None
    night = item["payload"]["night"]
    facts = _facts(conn, night) or {}
    detail = {k: facts[k] for k in ("hours", "sessions", "silent", "silent_min", "battery", "timezone") if k in facts}
    old = [r[0] for r in conn.execute(
        "SELECT id FROM ml_labels WHERE kind = ? AND ref_key = ? AND superseded_by IS NULL", (KIND, night))]
    label_id = conn.execute(
        "INSERT INTO ml_labels (kind, ref_key, start_ts, end_ts, value, detail_json, source) "
        "VALUES (?, ?, ?, ?, ?, ?, 'review')",
        (KIND, night, _iso(facts["start"]) if facts else night, _iso(facts["end"]) if facts else night, action,
         json.dumps(detail))).lastrowid
    conn.executemany("UPDATE ml_labels SET superseded_by = ? WHERE id = ?", [(label_id, i) for i in old])
    labels.refresh_summary(conn, night)
    return {"close": ("resolved", ANSWERS[action][0]),
            "ledger": {"table": "ml_labels", "label_id": label_id, "superseded": old}}


def undo(conn, item: dict, action_row: dict) -> None:
    led = (action_row.get("after") or {}).get("ledger") or {}
    if led.get("table") != "ml_labels":
        return
    # A label is never deleted: one that supersedes itself is withdrawn.
    conn.execute("UPDATE ml_labels SET superseded_by = id WHERE id = ?", (led["label_id"],))
    conn.executemany("UPDATE ml_labels SET superseded_by = NULL WHERE id = ?", [(i,) for i in led["superseded"]])
    labels.refresh_summary(conn, item["payload"]["night"])


register(DOMAIN, KIND, Kind(explain=explain, apply=apply, undo=undo))
