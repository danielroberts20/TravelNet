"""
database/review/ml_cluster_suggestion.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The location ``ml_cluster_suggestion`` kind: where the place clusters (ml/location/place_clusters/) disagree with the
named places. Three forms:

    merge  one cluster holds stops of two named places. The card links to the merge dialog.
    sub    a regular spot away from a place's pin with no sub-place there. "name_spot" creates one.
    new    a regular spot that is in no named place. "rename" adds it as a place.

Nothing is applied on its own. What the other Location finders already ask about (a queued or dismissed card near the
spot) is left to them. An answer is a row in ``ml_labels``; Undo supersedes it. A card is matched to what is queued by
its form and position, so a dismissed one is not raised again when its cluster moves a little.
"""
from __future__ import annotations

import json
from collections import Counter
from datetime import date, datetime, timedelta, timezone

from config import general
from config.editable import get_value
from database.connection import get_conn, to_iso_str
from database.review.queue import STATUS_DISMISSED, STATUS_OPEN
from database.review.registry import Conflict, Kind, register
from database.review.sub_place_review import (DOMAIN, _circle, _explanation, _generic_actions, apply_spot, undo_spot)
from database.review.sub_place_scan import _close, _existing, _put, _sample
from ml.location.place_clusters import data, model

KIND = "ml_cluster_suggestion"
NEAR_M = 100                 # a card this close to the spot is about the same thing
OFF_PIN_M = 60               # nearer the pin than this is the place itself
MIN_STOPS, MIN_DAYS = 5, 3   # how regular a spot must be to be worth a sub-place or a place
MERGE_STOPS, MERGE_SHARE = 2, 0.2      # each of two places needs this much of a cluster
SCAN_KINDS = ("new_spot", "spot_fit", "place_overlap", "place_radius", "place_pin")
MERCHANT_DAYS, MERCHANT_SHARE = 2, 0.5


def _metres(a: dict, b: dict) -> float:
    return float(model.metres(a["latitude"], a["longitude"], b["latitude"], b["longitude"]))


def _places(conn) -> dict[int, dict]:
    return {r["id"]: {**dict(r), "radius_m": r["radius_m"] or general.LOCATION_CHANGE_RADIUS_M,
                      "name": (r["label"] or "").strip() or f"Place {r['id']}"}
            for r in conn.execute("SELECT id, label, latitude, longitude, radius_m FROM known_places "
                                  "WHERE deleted_at IS NULL AND merged_into IS NULL")}


def _asked(conn) -> tuple[list[dict], set[str]]:
    """The spots the other finders have a queued or dismissed card about, and the pairs they have asked about."""
    spots, pairs = [], set()
    marks = ",".join("?" * len(SCAN_KINDS))
    for r in conn.execute(f"SELECT kind, ref_key, status, payload FROM review_queue WHERE domain = ? AND kind IN ({marks})",
                          (DOMAIN, *SCAN_KINDS)):
        if r["kind"] == "place_overlap":
            pairs.add(r["ref_key"])
        if r["status"] in (STATUS_OPEN, STATUS_DISMISSED):
            payload = json.loads(r["payload"] or "{}")
            spots += [p for p in [payload, *payload.get("places", [])] if "latitude" in p]
    return spots, pairs


def candidates(conn) -> list[dict]:
    """Every suggestion the clusters support now, the most visited first."""
    places, live = _places(conn), data.survivors(conn)
    subs = [dict(r) for r in conn.execute(
        "SELECT name, latitude, longitude, radius_m FROM sub_places WHERE archived_at IS NULL "
        "AND latitude IS NOT NULL AND radius_m IS NOT NULL")]
    asked, pairs = _asked(conn)
    out = []
    for stops in data.clusters(conn).values():
        lat, lon = model.centre([s["lat"] for s in stops], [s["lon"] for s in stops])
        here = {"latitude": lat, "longitude": lon}
        days = sorted({s["date"] for s in stops})
        counts = Counter(live[s["known_place_id"]] for s in stops if s["known_place_id"] in live)
        top = counts.most_common(1)
        main = places.get(top[0][0]) if top and 2 * top[0][1] >= len(stops) else None
        strong = [p for p, n in counts.most_common() if n >= MERGE_STOPS and n >= MERGE_SHARE * len(stops)]
        regular = len(stops) >= MIN_STOPS and len(days) >= MIN_DAYS
        payload = {**here, "stops": len(stops), "days": len(days), "first": days[0], "last": days[-1],
                   "typical_mins": round(sorted(s["mins"] for s in stops)[len(stops) // 2]),
                   "radius_m": min(60, max(20, 5 * round(max(_metres(here, _at(s)) for s in stops) / 5))),
                   "points": _sample([_at(s) for s in stops])}
        if len(strong) >= 2 and len(days) >= MIN_DAYS:
            first, second = sorted(strong[:2])
            if f"{first}|{second}" in pairs:
                continue
            payload.update(type="merge", places=[places[first], places[second]])
        elif any(_metres(here, spot) <= NEAR_M for spot in asked) or not regular:
            continue
        elif main is None:
            if any(_metres(here, p) <= p["radius_m"] for p in places.values()):
                continue
            payload.update(type="new", **_hints(conn, here, days))
        elif (main["label"] or "").strip() and _metres(here, main) > OFF_PIN_M \
                and not any(_metres(here, s) <= NEAR_M for s in subs):
            payload.update(type="sub", known_place_id=main["id"], place=main["name"], **_hints(conn, here, days))
        else:
            continue
        out.append(payload)
    return sorted(out, key=lambda p: (-p["days"], -p["stops"], p["first"]))


def _at(stop: dict) -> dict:
    return {"latitude": stop["lat"], "longitude": stop["lon"]}


def _hints(conn, here: dict, days: list[str]) -> dict:
    """What might name the spot: its address as geocoded, and a merchant paid on most of the days spent there."""
    row = conn.execute("SELECT display_name, road, suburb FROM places WHERE lat_snap = ? AND lon_snap = ? "
                       "AND display_name IS NOT NULL",
                       (round(here["latitude"], 3), round(here["longitude"], 3))).fetchone()
    address = ", ".join(x for x in (row["road"], row["suburb"]) if x) or row["display_name"] if row else None
    paid: dict[str, set] = {}
    for merchant, day in conn.execute(
            "SELECT merchant, substr(timestamp, 1, 10) FROM transactions WHERE COALESCE(merchant, '') != '' "
            "AND COALESCE(is_internal, 0) = 0 AND COALESCE(state, '') != 'REVERTED'"):
        paid.setdefault(merchant, set()).add(day)
    there = set(days)
    found = sorted((-len(on & there), name) for name, on in paid.items()
                   if len(on & there) >= MERCHANT_DAYS and len(on & there) >= MERCHANT_SHARE * len(on))
    return {"address": address, "merchant": found[0][1] if found else None}


def _title(p: dict) -> str:
    if p["type"] == "merge":
        return f"{p['places'][0]['name']} and {p['places'][1]['name']} look like one spot"
    if p["type"] == "sub":
        return f"A regular spot away from the middle of {p['place']}"
    return "A spot you keep stopping at is not a place yet"


def raise_cards(conn, now: datetime | None = None) -> dict:
    """Raise, refresh and close cards to match the clusters, new ones within the weekly cap. Commits."""
    now = now or datetime.now(timezone.utc)
    queued = _existing(conn, KIND)
    week_ago = (now - timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%SZ")
    asked = conn.execute("SELECT COUNT(*) FROM review_queue WHERE domain = ? AND kind = ? AND created_at >= ?",
                         (DOMAIN, KIND, week_ago)).fetchone()[0]
    room = int(get_value("LOC_CLUSTER_CARDS_PER_WEEK", 3)) - asked
    raised, kept, used = 0, set(), set()
    for found in candidates(conn):
        near = sorted((_metres(found, e["payload"]), e["id"], e) for e in queued
                      if e["id"] not in used and e["payload"]["type"] == found["type"]
                      and _metres(found, e["payload"]) <= NEAR_M)
        same = near[0][2] if near else None
        if same is None and raised >= room:
            continue
        ref_key = same["ref_key"] if same else f"{found['type']}|{found['latitude']:.4f},{found['longitude']:.4f}"
        new = _put(conn, KIND, ref_key, _title(found), found, same)
        raised += new
        if same:
            used.add(same["id"])
            kept.add(same["id"])
    closed = _close(conn, [e["id"] for e in queued if e["status"] == STATUS_OPEN and e["id"] not in kept],
                    "no longer applies")
    conn.commit()
    return {"raised": raised, "closed": closed}


def _day(value: str) -> str:
    return date.fromisoformat(value).strftime("%-d %b %Y")


def explain(conn, item: dict) -> dict:
    if item["status"] != STATUS_OPEN and item.get("explanation"):
        return item["explanation"]
    p = item["payload"]
    rows = [["Stops", str(p["stops"])], ["Days", str(p["days"])], ["First", _day(p["first"])],
            ["Last", _day(p["last"])], ["Typical stay", f"{p['typical_mins']} min"]]
    if p.get("address"):
        rows.append(["Address there", p["address"]])
    if p.get("merchant"):
        rows.append(["Often paid on those days", p["merchant"]])
    circles = [_circle(x, x["name"]) for x in _places(conn).values() if _metres(x, p) <= x["radius_m"] + NEAR_M]
    links, actions = [], []
    suggestion = {"action": "ask_later", "confidence": "low", "code": "cluster", "params": {},
                  "reason": "Name it if you know what is here, or dismiss it."}
    if p["type"] == "merge":
        a, b = p["places"]
        headline = f"Your stops at {a['name']} and {b['name']} are one group."
        reason = "Grouped by where you stop, without the place names, these fall together."
        links = [{"label": "Merge…", "to": f"/location/places?merge={a['id']},{b['id']}"}]
        suggestion["reason"] = "Use Merge if they are one place."
    elif p["type"] == "sub":
        headline = f"You keep stopping at one spot away from the middle of {p['place']}."
        reason = "Your stops form their own group there and no sub-place covers it."
        actions = [{"id": "name_spot", "label": "Name it", "reversible": True, "needs": ["name"],
                    "defaults": {"radius_m": p["radius_m"]},
                    "consequence": "Creates a sub-place here and fills in your past visits. Undo archives it again."}]
        links = [{"label": "Open place", "to": f"/location/places?place={p['known_place_id']}"}]
    else:
        headline = "You keep stopping somewhere that is not one of your places."
        reason = "Your stops form a group outside every place you have named."
        actions = [{"id": "rename", "label": "Name this place", "reversible": True, "needs": ["name"], "defaults": {},
                    "consequence": "Adds a place here. Undo removes it, unless it has visits by then."}]
    circles.append(_circle(p, "This group", "proposed"))
    return _explanation(KIND, headline, reason, rows, actions + _generic_actions(["not_a_place", "separate_places", "other"]),
                        suggestion, links, {"circles": circles, "points": p.get("points", [])})


def _label(conn, item: dict, action: str, place_id: int, name: str) -> int:
    p = item["payload"]
    return conn.execute(
        "INSERT INTO ml_labels (kind, ref_key, entity_id, start_ts, end_ts, value, detail_json, source) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, 'review')",
        (KIND, item["ref_key"], place_id, p["first"], p["last"], action, json.dumps({"name": name}))).lastrowid


def apply(conn, item: dict, action: str, params: dict, ctx: dict) -> dict | None:
    p = item["payload"]
    name = str(params.get("name") or "").strip()
    if action == "name_spot" and p["type"] == "sub":
        out = apply_spot(conn, item, action, params, ctx)     # writes the sub-place on its own connection first
        out["ledger"] = {**out["ledger"], "label_id": _label(conn, item, action, p["known_place_id"], name)}
        return out
    if action == "rename" and p["type"] == "new":
        if not name or len(name) > 80:
            raise ValueError("give the place a name of up to 80 characters")
        from triggers.location_change import AlreadyKnownPlaceError, add_known_place_at
        try:
            place_id = add_known_place_at(p["latitude"], p["longitude"], label=name)
        except AlreadyKnownPlaceError as e:
            raise ValueError(str(e))
        return {"close": ("resolved", f"added {name}"), "before": {}, "after": {},
                "ledger": {"place_id": place_id, "label_id": _label(conn, item, action, place_id, name)}}
    return None


def undo(conn, item: dict, action_row: dict):
    led = (action_row.get("after") or {}).get("ledger") or {}
    if "label_id" not in led:
        return None
    after_commit = None
    if "sub_place_id" in led:
        after_commit = undo_spot(conn, item, action_row)
    else:
        if conn.execute("SELECT 1 FROM place_visits WHERE known_place_id = ? LIMIT 1", (led["place_id"],)).fetchone():
            raise Conflict("that place has visits now; delete it from the Places page instead")
        conn.execute("UPDATE known_places SET deleted_at = ? WHERE id = ? AND deleted_at IS NULL",
                     (to_iso_str(datetime.now(timezone.utc)), led["place_id"]))
    # A label is never deleted: one that supersedes itself is withdrawn.
    conn.execute("UPDATE ml_labels SET superseded_by = id WHERE id = ?", (led["label_id"],))
    return after_commit


register(DOMAIN, KIND, Kind(explain=explain, apply=apply, undo=undo))
