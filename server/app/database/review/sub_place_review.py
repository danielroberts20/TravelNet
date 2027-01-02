"""
database/review/sub_place_review.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The Location kinds raised by sub_place_scan.py: what each card says and what its buttons do.

    new_spot       "name_spot" creates the sub-place, "mark_main" creates one for the place itself (same name, type
                   "main"); undo archives it and removes the stays it made. If the place already has its own sub-place,
                   "mark_main" widens that one to cover the spot instead of making a second
    spot_fit       "widen" enlarges the sub-place; undo restores the old radius
    place_overlap  nothing of its own: the card links to the merge dialog, or is dismissed
    place_radius   "shrink" gives the place a smaller radius; undo restores what it had
    place_pin      "move_pin" moves the place's pin (widening only if something would fall outside); undo moves it back

Anything that changes a sub-place re-runs the rescan for that place once the change is committed, so the effect shows
at once (it writes stays only while SUB_PLACE_RESCAN_MODE is live).
"""

import hashlib
import json
from datetime import datetime, timezone

from config import general
from database.connection import to_iso_str
from database.location.sub_places.table import SubPlaceRecord, table as sub_places_table
from database.review.registry import Conflict, Kind, register

DOMAIN = "location"


def _hash(ex: dict) -> str:
    keys = ("headline", "reason", "evidence", "actions", "suggestion", "links", "map")
    return hashlib.sha1(json.dumps({k: ex[k] for k in keys}, sort_keys=True, default=str).encode()).hexdigest()[:16]


def _generic_actions(reasons: list[str]) -> list[dict]:
    return [
        {"id": "dismiss", "label": "Dismiss with a reason", "reversible": True, "needs": ["reason"], "defaults": {},
         "reasons": reasons, "consequence": "Closes this item and it is never raised again. Nothing else changes. Reversible."},
        {"id": "snooze", "label": "Snooze", "reversible": True, "needs": ["until"], "defaults": {"until": "7d"},
         "untils": ["1d", "7d"], "consequence": "Hides it for a day or a week. It returns by itself."},
        {"id": "ask_later", "label": "Ask me later", "reversible": True, "needs": [], "defaults": {},
         "consequence": "Moves it to the bottom of the list without deciding."},
    ]


def _explanation(kind: str, headline: str, reason: str, rows: list, actions: list, suggestion: dict,
                 links: list, map_: dict) -> dict:
    ex = {"version": 1, "type": kind, "headline": headline, "reason": reason, "cause": None,
          "evidence": {"table": {"columns": ["", ""], "rows": rows}, "diff": None, "more": {"api": {}, "manual": {}},
                       "truncated": 0},
          "context": {}, "account": None, "scope": {"source": "places", "currency": None}, "actions": actions,
          "suggestion": suggestion, "severity": None, "group_key": kind, "links": links, "map": map_}
    ex["hash"] = _hash(ex)
    return ex


def _circle(c: dict, label: str, style: str = "current") -> dict:
    return {"latitude": c["latitude"], "longitude": c["longitude"], "radius_m": c["radius_m"], "label": label, "style": style}


def _place_subs(conn, place_id: int) -> list[dict]:
    return [dict(r) for r in conn.execute(
        "SELECT id, name, latitude, longitude, radius_m FROM sub_places WHERE known_place_id = ? AND archived_at IS NULL "
        "AND latitude IS NOT NULL AND radius_m IS NOT NULL", (place_id,))]


def _rescan_place(place_id: int):
    def run():
        from database.location.sub_places.rescan import rescan
        rescan(place_id=place_id)
    return run


# --- new_spot --------------------------------------------------------------------------------------------------------

def explain_spot(conn, item: dict) -> dict:
    p = item["payload"]
    place_id = p["known_place_id"]
    place = conn.execute("SELECT label FROM known_places WHERE id = ?", (place_id,)).fetchone()
    if place is None:
        raise ValueError("the place behind this item is gone")
    hours = p["minutes"] / 60
    rows = [["Visits", str(p["visits"])], ["Time at the spot", f"{hours:.1f} h" if hours >= 1 else f"{p['minutes']} min"],
            ["First seen", str(p["first"])[:10]], ["Last seen", str(p["last"])[:10]]]
    actions = [{"id": "name_spot", "label": "Name it", "reversible": True, "needs": ["name"],
                "defaults": {"radius_m": p["radius_m"]},
                "consequence": "Creates a sub-place here and fills in your past visits. Undo archives it again."}]
    label = (place["label"] or "").strip()
    if label:
        wider = _main_to_widen(conn, place_id, label, p, p["radius_m"])
        actions.append({"id": "mark_main", "label": f"It's {label} itself", "reversible": True, "needs": [],
                        "defaults": {"radius_m": p["radius_m"]},
                        "consequence": (f"Widens your {label} circle to {wider[1]['radius_m']} m to cover this spot too. "
                                        "Undo puts it back.") if wider else
                                       (f"For when the spot is just {label}, not somewhere inside it. Time here then "
                                        "counts as known. Undo archives it again.")})
    circles = [_circle(s, s["name"]) for s in _place_subs(conn, place_id)]
    circles.append(_circle(p, "New spot", "proposed"))
    return _explanation(
        "new_spot", f"You keep stopping at one spot inside {p['place']}.",
        "No sub-place covers it, so these visits only say which place you were at.", rows,
        actions + _generic_actions(["not_a_place", "other"]),
        {"action": "name_spot", "confidence": "medium", "code": "repeat_spot", "reason": "Name it if you know what is here.",
         "params": {}},
        [{"label": "Open place", "to": f"/location/places?place={place_id}"}],
        {"circles": circles, "points": p.get("points", [])})


def _main_to_widen(conn, place_id: int, label: str, spot: dict, radius: int) -> tuple[dict, dict] | None:
    """The sub-place already named like the place, and the circle that would also cover ``spot``."""
    from database.review.sub_place_duplicates import alike, enclosing
    for s in _place_subs(conn, place_id):
        if alike(s["name"], label):
            circle = enclosing(s, {**spot, "radius_m": radius})
            return (s, circle) if circle else None
    return None


def apply_spot(conn, item: dict, action: str, params: dict, ctx: dict) -> dict | None:
    if action not in ("name_spot", "mark_main"):
        return None
    p = item["payload"]
    if action == "mark_main":
        place = conn.execute("SELECT label FROM known_places WHERE id = ?", (p["known_place_id"],)).fetchone()
        params = {"name": ((place and place["label"]) or "").strip()[:80], "type": "main"}
    name = str(params.get("name") or "").strip()
    if not name or len(name) > 80:
        raise ValueError("give the spot a name of up to 80 characters")
    try:
        radius = int(params.get("radius_m") or p["radius_m"])
    except (TypeError, ValueError):
        raise ValueError("radius must be a whole number of metres")
    if not 10 <= radius <= 200:
        raise ValueError("radius must be between 10 and 200 m")
    if action == "mark_main" and (wider := _main_to_widen(conn, p["known_place_id"], name, p, radius)):
        old, new = wider
        conn.execute("UPDATE sub_places SET latitude = ?, longitude = ?, radius_m = ? WHERE id = ?",
                     (new["latitude"], new["longitude"], new["radius_m"], old["id"]))
        return {"close": ("resolved", f"widened {old['name']}"), "before": {}, "after": {},
                "ledger": {"sub_place_id": old["id"], "old_circle": [old[k] for k in ("latitude", "longitude", "radius_m")],
                           "new_circle": [new[k] for k in ("latitude", "longitude", "radius_m")]},
                "after_commit": _rescan_place(p["known_place_id"])}
    type_name = str(params.get("type") or "").strip()
    type_id = sub_places_table.get_or_create_type(type_name) if type_name else None
    sub_id = sub_places_table.insert(SubPlaceRecord(
        known_place_id=p["known_place_id"], name=name, type_id=type_id,
        latitude=p["latitude"], longitude=p["longitude"], radius_m=radius))
    return {"close": ("resolved", f"named {name}"), "before": {}, "after": {}, "ledger": {"sub_place_id": sub_id},
            "after_commit": _rescan_place(p["known_place_id"])}


def undo_spot(conn, item: dict, action_row: dict):
    sub_id = action_row["after"]["ledger"]["sub_place_id"]
    place_id = item["payload"]["known_place_id"]
    ledger = action_row["after"]["ledger"]
    if "old_circle" in ledger:
        row = conn.execute("SELECT latitude, longitude, radius_m FROM sub_places WHERE id = ? AND archived_at IS NULL",
                           (sub_id,)).fetchone()
        if row is None or list(row) != ledger["new_circle"]:
            raise Conflict("the circle has changed since; set it on the Places page instead")
        conn.execute("UPDATE sub_places SET latitude = ?, longitude = ?, radius_m = ? WHERE id = ?",
                     (*ledger["old_circle"], sub_id))
        return _rescan_place(place_id)
    now = to_iso_str(datetime.now(timezone.utc))
    conn.execute("UPDATE sub_places SET archived_at = ? WHERE id = ? AND archived_at IS NULL", (now, sub_id))
    conn.execute("UPDATE visit_sub_places SET removed_at = ?, removed_reason = 'rescan' "
                 "WHERE sub_place_id = ? AND source = 'auto' AND removed_at IS NULL", (now, sub_id))
    if not _place_subs(conn, place_id):      # nothing left to be unsure about
        conn.execute("DELETE FROM visit_sub_place_status WHERE visit_id IN "
                     "(SELECT id FROM place_visits WHERE known_place_id = ?)", (place_id,))
    return _rescan_place(place_id)


# --- spot_fit --------------------------------------------------------------------------------------------------------

def _current_radius(conn, sub_id: int) -> int:
    row = conn.execute("SELECT radius_m FROM sub_places WHERE id = ? AND archived_at IS NULL", (sub_id,)).fetchone()
    if row is None:
        raise ValueError("the sub-place behind this item is gone")
    return row["radius_m"]


def explain_fit(conn, item: dict) -> dict:
    p = item["payload"]
    _current_radius(conn, p["sub_place_id"])
    old, new = p["radius_m"], p["new_radius_m"]
    rows = [["Radius now", f"{old} m"], ["Suggested", f"{new} m"], ["Hours counted now", f"{p['hours_now']}"],
            ["Hours counted then", f"{p['hours_then']}"], ["Visits it would gain", str(p["new_visits"])]]      # time no other sub-place already has
    actions = [{"id": "widen", "label": f"Widen to {new} m", "reversible": True, "needs": [], "defaults": {"radius_m": new},
                "consequence": "Changes the radius and works out your past visits again. Undo puts it back."}]
    circles = [_circle(s, s["name"]) for s in _place_subs(conn, p["known_place_id"])]
    circles.append(_circle({**p, "radius_m": new}, f"{new} m", "proposed"))
    return _explanation(
        "spot_fit", f"{p['name']} may be drawn too small.",
        f"You are often just outside its circle at {p['place']}.", rows,
        actions + _generic_actions(["circle_is_right", "other"]),
        {"action": "widen", "confidence": "medium", "code": "near_misses",
         "reason": "Check the dots on the map are really this spot.", "params": {"radius_m": new}},
        [{"label": "Move the pin", "to": f"/location/places?place={p['known_place_id']}"}],
        {"circles": circles, "points": p.get("points", [])})


def apply_fit(conn, item: dict, action: str, params: dict, ctx: dict) -> dict | None:
    if action != "widen":
        return None
    p = item["payload"]
    old = _current_radius(conn, p["sub_place_id"])
    new = int(params.get("radius_m") or p["new_radius_m"])
    if old != p["radius_m"]:
        raise Conflict("the radius has changed since this was suggested; scan again")
    if not old < new <= old + 50:
        raise ValueError("the new radius must be larger, by at most 50 m")
    conn.execute("UPDATE sub_places SET radius_m = ? WHERE id = ?", (new, p["sub_place_id"]))
    return {"close": ("resolved", f"widened to {new} m"), "before": {}, "after": {},
            "ledger": {"sub_place_id": p["sub_place_id"], "old_radius_m": old, "new_radius_m": new},
            "after_commit": _rescan_place(p["known_place_id"])}


def undo_fit(conn, item: dict, action_row: dict):
    ledger = action_row["after"]["ledger"]
    if _current_radius(conn, ledger["sub_place_id"]) != ledger["new_radius_m"]:
        raise Conflict("the radius has changed since; set it on the Places page instead")
    conn.execute("UPDATE sub_places SET radius_m = ? WHERE id = ?", (ledger["old_radius_m"], ledger["sub_place_id"]))
    return _rescan_place(item["payload"]["known_place_id"])


# --- place_overlap ---------------------------------------------------------------------------------------------------

def explain_overlap(conn, item: dict) -> dict:
    p = item["payload"]
    a, b = p["places"]
    rows = [["Moves between them", str(p["moves"])], ["Distance apart", f"{p['distance_m']} m"],
            [a["name"], f"radius {a['radius_m']} m"], [b["name"], f"radius {b['radius_m']} m"]]
    if "overlap_m" in p:
        rows += [[f"{x['name']} needs", f"{x['needed_m']} m"] for x in (a, b)]
        rows.append(["Still overlapping at those sizes", f"{p['overlap_m']} m"])
    return _explanation(
        "place_overlap", f"{a['name']} and {b['name']} may be one place.",
        "They still overlap with each cut down to where you stop, and you move back and forth between them.", rows,
        _generic_actions(["separate_places", "other"]),
        {"action": "ask_later", "confidence": "low", "code": "overlap",
         "reason": "Use Merge if they are one place.", "params": {}},
        [{"label": "Merge…", "to": f"/location/places?merge={a['id']},{b['id']}"},
         {"label": f"Open {a['name']}", "to": f"/location/places?place={a['id']}"},
         {"label": f"Open {b['name']}", "to": f"/location/places?place={b['id']}"}],
        {"circles": [_circle(a, a["name"]), _circle(b, b["name"])], "points": []})


# --- place_radius ----------------------------------------------------------------------------------------------------

def _place_now(conn, place_id: int) -> dict:
    """The place's pin and stored radius as they are now."""
    row = conn.execute("SELECT latitude, longitude, radius_m FROM known_places "
                       "WHERE id = ? AND deleted_at IS NULL AND merged_into IS NULL", (place_id,)).fetchone()
    if row is None:
        raise Conflict("that place no longer exists")
    return dict(row)


def _as_suggested(now: dict, p: dict) -> bool:
    return (now["radius_m"], now["latitude"], now["longitude"]) == (p["own_radius_m"], p["latitude"], p["longitude"])


def explain_radius(conn, item: dict) -> dict:
    p = item["payload"]
    old, new = p["radius_m"], p["new_radius_m"]
    still = [n["label"] for n in p["neighbours"] if n["still"]]
    alone = "days" in p          # suggested for how much it has been seen, not for reaching into a neighbour
    rows = [["Radius now", f"{old} m"], ["Suggested", f"{new} m"], ["Furthest you have stopped", f"{p['furthest_m']} m"],
            ["Stops counted", f"{p['stops']} on {p['days']} days" if alone else str(p["stops"])]]
    if alone:
        rows.append(["Time here beyond the new edge", f"{p['further_pct']}%"])
    if p["neighbours"]:
        rows += [["Overlaps now", ", ".join(n["label"] for n in p["neighbours"])],
                 ["Would still overlap", ", ".join(still) or "nothing"]]
    why = (f"You have stopped here on {p['days']} days, and every stop is well inside a smaller circle." if alone else
           "Its circle reaches into a neighbouring place, and every stop you have made there is well inside it.")
    actions = [{"id": "shrink", "label": f"Shrink to {new} m", "reversible": True, "needs": [],
                "defaults": {"radius_m": new},
                "consequence": "Applies from now on; past visits stay as they are. Undo puts the old radius back."}]
    circles = [{**_circle(p, f"{old} m"), "frame": True}]
    circles += [_circle(n, n["label"]) for n in p["neighbours"]]
    circles.append(_circle({**p, "radius_m": new}, f"{new} m", "proposed"))
    return _explanation(
        "place_radius", f"{p['place']} is drawn bigger than you use it.",
        why, rows,
        actions + _generic_actions(["circle_is_right", "other"]),
        {"action": "shrink", "confidence": "medium", "code": "unused_area",
         "reason": "Check the map: the dashed circle should still cover the whole place.", "params": {"radius_m": new}},
        [{"label": "Open place", "to": f"/location/places?place={p['known_place_id']}"}],
        {"circles": circles, "points": p.get("points", [])})


def apply_radius(conn, item: dict, action: str, params: dict, ctx: dict) -> dict | None:
    if action != "shrink":
        return None
    p = item["payload"]
    if not _as_suggested(_place_now(conn, p["known_place_id"]), p):
        raise Conflict("the place has changed since this was suggested; scan again")
    new = int(params.get("radius_m") or p["new_radius_m"])
    if not general.LOCATION_STATIONARITY_RADIUS_M <= new < p["radius_m"]:
        raise ValueError(f"the new radius must be smaller, and at least {general.LOCATION_STATIONARITY_RADIUS_M} m")
    conn.execute("UPDATE known_places SET radius_m = ? WHERE id = ?", (new, p["known_place_id"]))
    return {"close": ("resolved", f"shrunk to {new} m"), "before": {}, "after": {},
            "ledger": {"known_place_id": p["known_place_id"], "old_radius_m": p["own_radius_m"], "new_radius_m": new}}


def undo_radius(conn, item: dict, action_row: dict):
    ledger = action_row["after"]["ledger"]
    if _place_now(conn, ledger["known_place_id"])["radius_m"] != ledger["new_radius_m"]:
        raise Conflict("the radius has changed since; set it on the Places page instead")
    conn.execute("UPDATE known_places SET radius_m = ? WHERE id = ?",
                 (ledger["old_radius_m"], ledger["known_place_id"]))


# --- place_pin -------------------------------------------------------------------------------------------------------

def explain_pin(conn, item: dict) -> dict:
    p = item["payload"]
    old, new = p["radius_m"], p["new_radius_m"]
    rows = [["Pin would move", f"{p['move_m']} m"], ["Your time there", f"{p['share']}% of your stops at this place"],
            ["Radius", f"{old} m" if new == old else f"{old} m, widened to {new} m to keep everything inside"]]
    actions = [{"id": "move_pin", "label": "Move pin", "reversible": True, "needs": [], "defaults": {},
                "consequence": "Applies from now on; past visits stay as they are. Undo moves it back."}]
    there = {"latitude": p["new_latitude"], "longitude": p["new_longitude"], "radius_m": new}
    circles = [{**_circle(p, "Circle now"), "frame": True}, _circle({**p, "radius_m": 10}, "Pin now"),
               _circle(there, "New pin", "proposed")]
    return _explanation(
        "place_pin", f"{p['place']}'s pin is not where you spend your time.",
        "Most of your stops at this place are in one spot away from the pin.", rows,
        actions + _generic_actions(["pin_is_right", "other"]),
        {"action": "move_pin", "confidence": "medium", "code": "off_centre",
         "reason": "Check the map: the dots should be the place itself.", "params": {}},
        [{"label": "Open place", "to": f"/location/places?place={p['known_place_id']}"}],
        {"circles": circles, "points": p.get("points", [])})


def apply_pin(conn, item: dict, action: str, params: dict, ctx: dict) -> dict | None:
    if action != "move_pin":
        return None
    p = item["payload"]
    if not _as_suggested(_place_now(conn, p["known_place_id"]), p):
        raise Conflict("the place has changed since this was suggested; scan again")
    radius = p["own_radius_m"] if p["new_radius_m"] == p["radius_m"] else p["new_radius_m"]
    conn.execute("UPDATE known_places SET latitude = ?, longitude = ?, radius_m = ? WHERE id = ?",
                 (p["new_latitude"], p["new_longitude"], radius, p["known_place_id"]))
    return {"close": ("resolved", f"pin moved {p['move_m']} m"), "before": {}, "after": {},
            "ledger": {"known_place_id": p["known_place_id"],
                       "old": [p["latitude"], p["longitude"], p["own_radius_m"]],
                       "new": [p["new_latitude"], p["new_longitude"], radius]}}


def undo_pin(conn, item: dict, action_row: dict):
    ledger = action_row["after"]["ledger"]
    now = _place_now(conn, ledger["known_place_id"])
    if [now["latitude"], now["longitude"], now["radius_m"]] != ledger["new"]:
        raise Conflict("the place has changed since; set it on the Places page instead")
    conn.execute("UPDATE known_places SET latitude = ?, longitude = ?, radius_m = ? WHERE id = ?",
                 (*ledger["old"], ledger["known_place_id"]))


def _no_apply(conn, item, action, params, ctx):
    return None


def _no_undo(conn, item, action_row):
    return None


register(DOMAIN, "new_spot", Kind(explain=explain_spot, apply=apply_spot, undo=undo_spot))
register(DOMAIN, "spot_fit", Kind(explain=explain_fit, apply=apply_fit, undo=undo_fit))
register(DOMAIN, "place_radius", Kind(explain=explain_radius, apply=apply_radius, undo=undo_radius))
register(DOMAIN, "place_pin", Kind(explain=explain_pin, apply=apply_pin, undo=undo_pin))
register(DOMAIN, "place_overlap", Kind(explain=explain_overlap, apply=_no_apply, undo=_no_undo))
