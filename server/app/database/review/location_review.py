"""
database/review/location_review.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The location kinds in the shared review queue: ``suspicious_jump`` and ``unnamed_place``.

Both explanations are deterministic text built from the stored rows (no AI call) and both are read-only: nothing here changes
a GPS fix or a place. The generic actions (dismiss, snooze, ask later) record the owner's decision; naming a place and viewing
a day on the map stay on their own Location pages, which the explanation links to (``links``).

* ``suspicious_jump``: looks at the fix before, the fix itself and the fixes after it. If a later fix is back near the one
  before, it was a single bad reading; if the later fixes stay at the new spot, the phone really moved (a trip with no flight
  on record, or a gap in logging) and a person decides.
* ``unnamed_place``: a visited place with no label. A single short pass is probably not worth a name; a place visited
  repeatedly or for a long time is.
"""

import hashlib
import json

from database.review.registry import Kind, register
from util import haversine_m

DOMAIN = "location"
NEAR_M = 5_000.0                 # "back near" or "stayed near"
AFTER_FIXES = 3
WORTH_NAMING_VISITS = 3
WORTH_NAMING_MINUTES = 60


def _hash(ex: dict) -> str:
    return hashlib.sha1(json.dumps({k: ex[k] for k in ("headline", "reason", "evidence", "actions", "suggestion", "links")},
                                   sort_keys=True, default=str).encode()).hexdigest()[:16]


def _actions(reasons: list[str], untils=("1d", "7d")) -> list[dict]:
    return [
        {"id": "dismiss", "label": "Dismiss with a reason", "reversible": True, "needs": ["reason"], "defaults": {}, "reasons": reasons,
         "consequence": "Closes this item and it is never raised again. Nothing else changes. Reversible."},
        {"id": "snooze", "label": "Snooze", "reversible": True, "needs": ["until"], "defaults": {"until": "7d"}, "untils": list(untils),
         "consequence": "Hides it for a day or a week. It returns by itself."},
        {"id": "ask_later", "label": "Ask me later", "reversible": True, "needs": [], "defaults": {},
         "consequence": "Moves it to the bottom of the list without deciding."},
    ]


def _fix(row) -> list:
    return [str(row["timestamp"])[:19].replace("T", " "), f"{row['latitude']:.4f}, {row['longitude']:.4f}"]


# --- suspicious_jump -------------------------------------------------------------------------------------------------

def explain_jump(conn, item: dict) -> dict:
    p = item["payload"] or {}
    oid = p.get("overland_id")
    cur = conn.execute("SELECT id, timestamp, latitude, longitude FROM location_overland WHERE id = ?", (oid,)).fetchone()
    if cur is None:
        raise ValueError("the GPS fix behind this item is gone")
    prev = conn.execute("SELECT id, timestamp, latitude, longitude FROM location_overland WHERE timestamp < ? ORDER BY timestamp DESC LIMIT 1",
                        (cur["timestamp"],)).fetchone()
    after = conn.execute("SELECT id, timestamp, latitude, longitude FROM location_overland WHERE timestamp > ? ORDER BY timestamp LIMIT ?",
                         (cur["timestamp"], AFTER_FIXES)).fetchall()
    km, speed = p.get("distance_km"), p.get("speed_kmh")
    rows = []
    if prev:
        rows.append(["Fix before", *_fix(prev), "0"])
    rows.append(["This fix", *_fix(cur), f"{km:g}" if km is not None else "?"])
    back = False
    stayed = False
    for a in after:
        d_prev = haversine_m(prev["latitude"], prev["longitude"], a["latitude"], a["longitude"]) / 1000 if prev else None
        d_cur = haversine_m(cur["latitude"], cur["longitude"], a["latitude"], a["longitude"])
        rows.append(["Fix after", *_fix(a), f"{d_prev:.1f}" if d_prev is not None else "?"])
        back = back or (prev is not None and d_prev * 1000 <= NEAR_M)
        stayed = stayed or d_cur <= NEAR_M
    out_leg = prev is not None and conn.execute(
        "SELECT 1 FROM review_queue WHERE domain = 'location' AND kind = 'suspicious_jump' AND ref_key = ?", (str(prev["id"]),)).fetchone()
    day = str(cur["timestamp"])[:10]
    links = [{"label": "View on the map", "to": f"/location/live?date={day}"}]
    how = f"{km:g} km" + (f" at about {speed} km/h" if speed else "")
    if out_leg:
        cause = {"code": "return_leg", "text": "The fix before this one was itself a jump, so this is the track coming back from one bad reading."}
        sug = {"action": "dismiss", "confidence": "high", "code": "return_leg",
               "reason": "It is the return leg of the earlier jump; one bad fix raises two items.", "params": {"reason": "bad_fix"}}
    elif back:
        cause = {"code": "isolated_fix", "text": "A later fix is back near the fix before this one, so this looks like a single bad reading."}
        sug = {"action": "dismiss", "confidence": "high", "code": "isolated_fix",
               "reason": "The track returns to where it was, so one fix was wrong and the rest is fine.", "params": {"reason": "bad_fix"}}
    elif after and stayed:
        cause = {"code": "moved", "text": "The fixes after this one stay at the new spot, so the phone really moved: a trip with no flight on record, or a gap in logging."}
        sug = {"action": "ask_later", "confidence": "low", "code": "moved",
               "reason": "If it was a flight, add it from the Location page; if the phone was off, dismiss it as real travel.", "params": {}}
    else:
        cause = {"code": "unknown", "text": "There are not enough later fixes yet to tell a bad reading from real movement."}
        sug = {"action": "snooze", "confidence": "low", "code": "too_recent",
               "reason": "Wait for a few more fixes, then it explains itself.", "params": {"until": "1d"}}
    ex = {
        "version": 1, "type": "suspicious_jump",
        "headline": f"The GPS jumped {how} between two fixes on {day} with no flight on record.",
        "reason": "A jump that far and fast is faster than an airliner, so it is a bad fix, a gap in logging, or a flight that was not recorded.",
        "cause": cause,
        "evidence": {"table": {"columns": ["", "Time (UTC)", "Lat, lon", "Km from the fix before"], "rows": rows}, "diff": None,
                     "more": {"api": {}, "manual": {}}, "truncated": 0},
        "context": {}, "account": None, "scope": {"source": "gps", "currency": None},
        "actions": _actions(["bad_fix", "real_travel", "other"]), "suggestion": sug, "severity": None,
        "group_key": f"suspicious_jump|{cause['code']}", "links": links,
    }
    ex["hash"] = _hash(ex)
    return ex


# --- unnamed_place ---------------------------------------------------------------------------------------------------

def explain_place(conn, item: dict) -> dict:
    p = item["payload"] or {}
    pid = p.get("known_place_id")
    row = conn.execute("SELECT id, label, visit_count, total_time_mins, last_visited FROM known_places WHERE id = ?", (pid,)).fetchone()
    if row is None:
        raise ValueError("the place behind this item is gone")
    visits, minutes = row["visit_count"] or 0, round(row["total_time_mins"] or 0)
    near = p.get("near")
    rows = [["Visits", str(visits)], ["Time spent there", f"{minutes} min"], ["Last visited", str(row["last_visited"] or "?")[:10]],
            ["Near", near or "unknown"]]
    if visits >= WORTH_NAMING_VISITS or minutes >= WORTH_NAMING_MINUTES:
        cause = {"code": "worth_naming", "text": "You have been here several times or for a long while, so a name would help the day views and Trevor."}
        sug = {"action": "ask_later", "confidence": "medium", "code": "worth_naming",
               "reason": "Name it from the Places page; this item closes by itself once it has a name.", "params": {}}
    else:
        cause = {"code": "passing", "text": "A short, single stop: probably somewhere you passed through."}
        sug = {"action": "dismiss", "confidence": "medium", "code": "passing",
               "reason": f"One short visit ({minutes} min) is not worth a name.", "params": {"reason": "not_a_place"}}
    ex = {
        "version": 1, "type": "unnamed_place",
        "headline": f"A place you visited{' near ' + near if near else ''} has no name.",
        "reason": "Named places label your days on the map and in the day view; this one is still just coordinates.",
        "cause": cause,
        "evidence": {"table": {"columns": ["", ""], "rows": rows}, "diff": None, "more": {"api": {}, "manual": {}}, "truncated": 0},
        "context": {}, "account": None, "scope": {"source": "places", "currency": None},
        "actions": _actions(["not_a_place", "other"]), "suggestion": sug, "severity": None,
        "group_key": f"unnamed_place|{cause['code']}",
        "links": [{"label": "Name it…", "to": f"/location/places?place={pid}"}],
    }
    ex["hash"] = _hash(ex)
    return ex


def _no_apply(conn, item, action, params, ctx):
    return None


def _no_undo(conn, item, action_row):
    return None


register(DOMAIN, "suspicious_jump", Kind(explain=explain_jump, apply=_no_apply, undo=_no_undo))
register(DOMAIN, "unnamed_place", Kind(explain=explain_place, apply=_no_apply, undo=_no_undo))
