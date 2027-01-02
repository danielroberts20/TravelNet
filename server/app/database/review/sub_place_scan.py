"""
database/review/sub_place_scan.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Finders that raise sub-place and place suggestions into the Location review queue.

    new_spot       the owner keeps stopping at one spot inside a place where no sub-place is
    spot_fit       widening a sub-place a little would pick up visits or hours it now misses
    place_overlap  two places still overlap once each is cut down to its stops, and the owner moves between them
    place_radius   a place's circle is bigger than the stops inside it need, and either it reaches into a neighbour's
                   or it has been stopped at on enough days to be sure
    place_pin      most of the time at a place is spent well away from its pin
    duplicate_spot two sub-places of one place have the same or nearly the same name (sub_place_duplicates.py)

A stop outside a place's circle never counts for it: a visit can include a trip away.

Nothing here changes a place or sub-place. The card's own actions do (sub_place_review.py). An item is matched to
what is already in the queue (in any state), so a dismissed suggestion is not raised again. An open item is refreshed
as visits build up and closed once it no longer applies. One it closed itself comes back if it applies again.

``scan(only=...)`` looks at just those places, for the refresh after an edit (place_refresh.py): it raises, refreshes
and closes nothing about any other place.

``still_stretches`` and ``cluster_spots`` are pure (tested directly).
"""

import json
import logging
import math
from collections import Counter
from datetime import datetime, timezone

from config import general
from database.connection import get_conn
from database.location.sub_places.attribution import AREA_RADIUS_RATIO, _epoch, scored_stays, usable_points
from database.review.queue import STATUS_OPEN, STATUS_RESOLVED, table as queue
from util import haversine_m

logger = logging.getLogger(__name__)

DOMAIN = "location"
STILL_M = 30                 # points this close to where a stretch began count as staying put
STILL_MINS = 10
CLUSTER_M = 40               # stretches whose centres are this close are one spot
SAME_SPOT_M = 50             # a cluster this close to a queued one is the same suggestion
EDGE_M = 25                  # closer than this to a circle is that sub-place's business, not a new spot
WIDEN_STEPS = (5, 10, 15, 20, 25)
FIT_MIN_HOURS = 5.0          # or: at least this many more hours, and a quarter more than now
OVERLAP_GAP_SECS = 30 * 60
MAX_POINTS = 150             # per card map
RADIUS_SPARE_M = 25          # room left beyond the furthest stop when a place is made smaller
SHRINK_MIN_M = 100           # a smaller saving than this is not worth a card
SHRINK_MIN_STOPS = 2
PIN_MIN_MOVE_M = 50          # a pin this close to where the time is spent is left alone
PIN_MIN_SHARE = 0.6          # that spot must hold this much of the time, or the place has no one centre
PIN_NEIGHBOUR_M = 75         # a spot this near another pin is that place's business
OVERLAP_SLACK_M = 25         # circles that would only just touch are not "one place"
ALONE_MIN_DAYS = 5           # with no neighbour to make room for, a circle is only cut after stops on this many days
ALONE_MAX_FURTHER = 0.05     # and only if no more than this share of the time there was beyond the new edge
ALONE_MAX_GAP_SECS = 3600    # a silence longer than this counts as this much time


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _dist(a, b) -> float:
    return haversine_m(a["latitude"], a["longitude"], b["latitude"], b["longitude"])


def _sample(points: list[dict]) -> list[list[float]]:
    step = max(1, len(points) // MAX_POINTS)
    return [[round(p["latitude"], 6), round(p["longitude"], 6)] for p in points[::step][:MAX_POINTS]]


def still_stretches(points: list[dict], still_m: float = STILL_M, min_mins: float = STILL_MINS) -> list[dict]:
    """Stretches spent within ``still_m`` of where they began, lasting at least ``min_mins``."""
    out, i = [], 0
    while i < len(points):
        j = i
        while j + 1 < len(points) and _dist(points[i], points[j + 1]) <= still_m:
            j += 1
        mins = (_epoch(points[j]["timestamp"]) - _epoch(points[i]["timestamp"])) / 60
        if mins >= min_mins:
            group = points[i:j + 1]
            out.append({"latitude": sum(p["latitude"] for p in group) / len(group),
                        "longitude": sum(p["longitude"] for p in group) / len(group),
                        "minutes": mins, "points": group,
                        "from": points[i]["timestamp"], "to": points[j]["timestamp"]})
            i = j + 1
        else:
            i += 1
    return out


def cluster_spots(stretches: list[dict], min_visits: int, min_mins: float) -> list[dict]:
    """Group stretches (each carrying ``visit_id``) into spots worth naming. The longest stretch seeds a spot."""
    groups: list[list[dict]] = []
    for s in sorted(stretches, key=lambda s: -s["minutes"]):
        for g in groups:
            if _dist(g[0], s) <= CLUSTER_M:
                g.append(s)
                break
        else:
            groups.append([s])
    spots = []
    for g in groups:
        visits = len({s["visit_id"] for s in g})
        minutes = sum(s["minutes"] for s in g)
        if visits < min_visits or minutes < min_mins:
            continue
        weight = sum(s["minutes"] for s in g)
        centre = {"latitude": sum(s["latitude"] * s["minutes"] for s in g) / weight,
                  "longitude": sum(s["longitude"] * s["minutes"] for s in g) / weight}
        points = [p for s in g for p in s["points"]]
        spread = sorted(_dist(centre, p) for p in points)[int(0.9 * (len(points) - 1))]
        radius = min(60, max(20, 5 * round((spread + 5) / 5)))
        spots.append({**centre, "radius_m": radius, "visits": visits, "minutes": round(minutes),
                      "first": min(s["from"] for s in g), "last": max(s["to"] for s in g), "points": _sample(points)})
    return spots


def match_queued(spots: list[dict], keys: list[str], queued: list[dict]) -> dict[int, dict]:
    """Pair each spot with the queued item about it, one to one: the same key first, then the nearest. Two spots close
    together must not both refresh one item."""
    pairs = sorted((e["ref_key"] != key, _dist(e["payload"], spot), i, j)
                   for i, (spot, key) in enumerate(zip(spots, keys))
                   for j, e in enumerate(queued)
                   if e["ref_key"] == key or _dist(e["payload"], spot) <= SAME_SPOT_M)
    matched, used = {}, set()
    for _, _, i, j in pairs:
        if i not in matched and j not in used:
            matched[i] = queued[j]
            used.add(j)
    return matched


def _existing(conn, kind: str) -> list[dict]:
    rows = conn.execute("SELECT id, ref_key, status, resolved_by, payload FROM review_queue WHERE domain = ? AND kind = ?",
                        (DOMAIN, kind)).fetchall()
    return [{**dict(r), "payload": json.loads(r["payload"] or "{}")} for r in rows]


def _put(conn, kind: str, ref_key: str, title: str, payload: dict, existing: dict | None) -> int:
    """Raise a new item, refresh an open one, or reopen one a scan closed. Returns 1 if a new item was raised.

    Commits, so that a scan never holds the write lock while it reads the next place's GPS fixes."""
    from database.review import service
    if existing is None:
        item_id = queue.add(DOMAIN, kind, ref_key, title, payload, conn=conn)
    elif existing["status"] == STATUS_OPEN:
        queue.refresh(existing["id"], title, payload, conn=conn)
        item_id = existing["id"]
    elif existing["status"] == STATUS_RESOLVED and existing.get("resolved_by") == "auto":
        conn.execute("UPDATE review_queue SET status = 'open', resolution = NULL, resolved_at = NULL, resolved_by = NULL "
                     "WHERE id = ?", (existing["id"],))
        queue.refresh(existing["id"], title, payload, conn=conn)
        item_id = existing["id"]
    else:
        return 0
    if item_id is None:
        return 0
    try:
        service.annotate(conn, item_id)
    except Exception:
        logger.warning("Could not explain review item %s", item_id, exc_info=True)
    conn.commit()
    return int(existing is None)


def _close(conn, item_ids: list[int], resolution: str) -> int:
    for item_id in item_ids:
        conn.execute("UPDATE review_queue SET status = ?, resolution = ?, resolved_at = ?, resolved_by = 'auto' "
                     "WHERE id = ? AND status = 'open'", (STATUS_RESOLVED, resolution, _now(), item_id))
    conn.commit()
    return len(item_ids)


def _spans(stays: list[tuple], ids) -> list[tuple[float, float]]:
    """The time (epoch seconds) these sub-places keep, merged so nothing is counted twice."""
    spans = sorted((_epoch(a), _epoch(d)) for sid, a, d, score in stays
                   if sid in ids and score >= general.SUB_PLACE_MIN_CONFIDENCE)
    out: list[tuple[float, float]] = []
    for a, d in spans:
        if out and a <= out[-1][1]:
            out[-1] = (out[-1][0], max(out[-1][1], d))
        else:
            out.append((a, d))
    return out


def _seconds(spans, less=()) -> float:
    """Length of ``spans``, leaving out whatever ``less`` already covers."""
    total = 0.0
    for a, d in spans:
        total += d - a
        for x, y in less:
            total -= max(0.0, min(d, y) - max(a, x))
    return max(0.0, total)


def fit_for(sub: dict, subs: list[dict], visits: list[dict], base: dict[int, list[tuple]]) -> dict | None:
    """What widening this sub-place would add, or None if it is not worth suggesting. Time another sub-place already
    has is not a gain: only an area at least twice as wide is left out of that."""
    others = {s["id"] for s in subs if s["id"] != sub["id"] and s["radius_m"] < AREA_RADIUS_RATIO * sub["radius_m"]}

    def gain(step: int) -> tuple[int, float, float]:
        wider = [{**s, "radius_m": s["radius_m"] + step} if s["id"] == sub["id"] else s for s in subs]
        new_visits, before, added = 0, 0.0, 0.0
        for v in visits:
            if sub["id"] in v["rejected"]:
                continue
            old = _spans(base[v["id"]], {sub["id"]})
            new = _spans(scored_stays(wider, v["points"], general.SUB_PLACE_MIN_DWELL_MINS,
                                      general.SUB_PLACE_EXIT_TOLERANCE_MINS, only={sub["id"]}), {sub["id"]})
            taken = _spans(base[v["id"]], others)
            fresh = _seconds(new, taken)
            new_visits += not old and fresh >= general.SUB_PLACE_MIN_DWELL_MINS * 60
            before += _seconds(old)
            added += max(0.0, fresh - _seconds(old, taken))
        return new_visits, before / 3600, (before + added) / 3600

    top_visits, before, top_after = gain(WIDEN_STEPS[-1])
    top_hours = top_after - before
    by_visits = top_visits >= general.SUB_PLACE_FIT_MIN_VISITS
    by_hours = top_hours >= FIT_MIN_HOURS and top_hours >= 0.25 * max(before, 1.0)
    if not (by_visits or by_hours):
        return None
    for step in WIDEN_STEPS:      # the smallest widening that gets nearly all of it
        visits_gained, before, after = gain(step)
        if (not by_visits or visits_gained >= 0.9 * top_visits) and (not by_hours or after - before >= 0.9 * top_hours):
            break
    outer = sub["radius_m"] + step
    missed = [p for v in visits for p in v["points"] if sub["radius_m"] < _dist(sub, p) <= outer]
    return {"radius_m": sub["radius_m"], "new_radius_m": outer, "new_visits": visits_gained,
            "hours_now": round(before, 1), "hours_then": round(after, 1), "points": _sample(missed)}


def _load_place(conn, place_id: int) -> tuple[list[dict], list[dict]]:
    subs = [dict(r) for r in conn.execute(
        "SELECT id, name, latitude, longitude, radius_m FROM sub_places WHERE known_place_id = ? AND archived_at IS NULL "
        "AND latitude IS NOT NULL AND longitude IS NOT NULL AND radius_m IS NOT NULL", (place_id,))]
    visits = []
    for r in conn.execute("SELECT id, arrived_at, departed_at FROM place_visits_cleaned WHERE known_place_id = ? "
                          "AND departed_at IS NOT NULL ORDER BY arrived_at", (place_id,)).fetchall():
        points = [dict(p) for p in conn.execute(
            "SELECT timestamp, latitude, longitude, accuracy FROM location_unified_clean "
            "WHERE timestamp BETWEEN ? AND ? ORDER BY timestamp", (r["arrived_at"], r["departed_at"]))]
        rejected = {x[0] for x in conn.execute(
            "SELECT sub_place_id FROM visit_sub_places WHERE visit_id = ? AND removed_at IS NOT NULL "
            "AND COALESCE(removed_reason, '') != 'rescan'", (r["id"],))}
        visits.append({"id": r["id"], "rejected": rejected,
                       "points": usable_points(points, general.SUB_PLACE_MAX_ACCURACY_M)})
    return subs, visits


def _in_scope(place_id: int, only: set[int] | None, live: set[int]) -> bool:
    """True if this pass can say a card about the place no longer applies: it looked at it, or the place has gone."""
    return only is None or place_id in only or place_id not in live


def _pair_in_scope(ids: list[int], only: set[int] | None, live: set[int]) -> bool:
    """A pair is judged only when both places were looked at, or one of them has gone."""
    return only is None or all(i in only for i in ids) or any(i not in live for i in ids)


def scan_places(conn, stops: dict | None = None, only: set[int] | None = None) -> dict:
    """The new_spot and spot_fit finders, one place at a time. ``stops`` is filled with each place's stretches."""
    every = _places(conn)
    live = {p["id"] for p in every}
    places = [p for p in every if only is None or p["id"] in only]
    spots, fits = _existing(conn, "new_spot"), _existing(conn, "spot_fit")
    fits_by_key = {f["ref_key"]: f for f in fits}
    totals: Counter = Counter()
    wanted_fits: set[str] = set()
    covered: list[int] = []
    for place in places:
        subs, visits = _load_place(conn, place["id"])
        label = (place["label"] or "").strip() or f"unnamed place {place['id']}"

        outside = []
        for v in visits:
            for s in still_stretches(v["points"]):
                if stops is not None:
                    stops.setdefault(place["id"], []).append(s)
                if _inside(place, [s]) and not any(_dist(sub, s) <= sub["radius_m"] + EDGE_M for sub in subs):
                    outside.append({**s, "visit_id": v["id"]})
        mine = [e for e in spots if e["payload"].get("known_place_id") == place["id"]]
        found = cluster_spots(outside, general.SUB_PLACE_SPOT_MIN_VISITS, general.SUB_PLACE_SPOT_MIN_MINS)
        keys = [f"{place['id']}|{s['latitude']:.5f},{s['longitude']:.5f}" for s in found]
        matched = match_queued(found, keys, mine)
        for i, spot in enumerate(found):
            same = matched.get(i)
            ref_key = same["ref_key"] if same else keys[i]
            totals["new_spot"] += _put(conn, "new_spot", ref_key, f"Unnamed spot at {label}",
                                       {"known_place_id": place["id"], "place": label, **spot}, same)
        covered += [e["id"] for e in mine if e["status"] == STATUS_OPEN
                    and (not _inside(place, [e["payload"]])
                         or any(_dist(sub, e["payload"]) <= sub["radius_m"] + EDGE_M for sub in subs))]

        if not subs:
            continue
        base = {v["id"]: scored_stays(subs, v["points"], general.SUB_PLACE_MIN_DWELL_MINS,
                                      general.SUB_PLACE_EXIT_TOLERANCE_MINS) for v in visits}
        for sub in subs:
            fit = fit_for(sub, subs, visits, base)
            if fit is None:
                continue
            ref_key = f"{sub['id']}|{sub['radius_m']}"
            wanted_fits.add(ref_key)
            totals["spot_fit"] += _put(
                conn, "spot_fit", ref_key, f"{sub['name']} may be too small",
                {"known_place_id": place["id"], "place": label, "sub_place_id": sub["id"], "name": sub["name"],
                 "latitude": sub["latitude"], "longitude": sub["longitude"], **fit}, fits_by_key.get(ref_key))

    gone = [e["id"] for e in spots if e["status"] == STATUS_OPEN and e["payload"].get("known_place_id") not in live]
    totals["closed"] += _close(conn, covered + gone, "covered or removed")
    totals["closed"] += _close(conn, [f["id"] for f in fits if f["status"] == STATUS_OPEN and f["ref_key"] not in wanted_fits
                                      and _in_scope(f["payload"].get("known_place_id"), only, live)], "no longer needed")
    return {"new_spots": totals["new_spot"], "fits": totals["spot_fit"], "closed": totals["closed"]}


def _open_visit_stops(conn, place_id: int) -> list[dict]:
    """Stops of a visit still in progress, which the place must go on covering."""
    out = []
    for r in conn.execute("SELECT arrived_at FROM place_visits_cleaned WHERE known_place_id = ? AND departed_at IS NULL",
                          (place_id,)).fetchall():
        points = [dict(p) for p in conn.execute(
            "SELECT timestamp, latitude, longitude, accuracy FROM location_unified_clean "
            "WHERE timestamp >= ? ORDER BY timestamp", (r["arrived_at"],))]
        out += still_stretches(usable_points(points, general.SUB_PLACE_MAX_ACCURACY_M))
    return out


def _places(conn) -> list[dict]:
    """Live places, each with the radius in force (``own_radius_m`` is what is stored)."""
    places = [dict(r) for r in conn.execute(
        "SELECT id, label, latitude, longitude, radius_m FROM known_places WHERE deleted_at IS NULL AND merged_into IS NULL")]
    for p in places:
        p["own_radius_m"] = p["radius_m"]
        p["radius_m"] = p["radius_m"] or general.LOCATION_CHANGE_RADIUS_M
        p["name"] = (p["label"] or "").strip() or f"Place {p['id']}"
    return places


def _place_circles(conn, place_id: int) -> list[dict]:
    return [dict(r) for r in conn.execute(
        "SELECT latitude, longitude, radius_m FROM sub_places WHERE known_place_id = ? AND archived_at IS NULL "
        "AND latitude IS NOT NULL AND longitude IS NOT NULL AND radius_m IS NOT NULL", (place_id,))]


def _inside(place: dict, stops: list[dict]) -> list[dict]:
    return [s for s in stops if _dist(place, s) <= place["radius_m"]]


def needed_m(place: dict, stops: list[dict], subs: list[dict]) -> int:
    """The smallest circle that still covers every stop and sub-place of this place, to the next 25 m. The radius
    it has now when there are no stops to judge by."""
    inside = _inside(place, stops)
    if not inside:
        return place["radius_m"]
    need = max([general.LOCATION_STATIONARITY_RADIUS_M]
               + [_dist(place, s) + RADIUS_SPARE_M for s in inside]
               + [_dist(place, s) + s["radius_m"] for s in subs])
    return min(place["radius_m"], 25 * math.ceil(need / 25))


def shrink_for(place: dict, neighbours: list[dict], stops: list[dict], subs: list[dict]) -> dict | None:
    """A smaller radius that still covers every stop and sub-place, cutting no further than is needed to stop
    reaching into the neighbouring circles. None if that would not save enough to be worth suggesting."""
    overlapping = [n for n in neighbours if _dist(place, n) < place["radius_m"] + n["radius_m"]]
    stops = _inside(place, stops)
    if not overlapping or len(stops) < SHRINK_MIN_STOPS:
        return None
    # Where the two circles would just touch if both shrank in proportion.
    share = min(_dist(place, n) * place["radius_m"] / (place["radius_m"] + n["radius_m"]) for n in overlapping)
    new = max(needed_m(place, stops, subs), 25 * math.floor(round(share) / 25))
    if place["radius_m"] - new < SHRINK_MIN_M:
        return None
    return {"radius_m": place["radius_m"], "new_radius_m": new,
            "furthest_m": round(max(_dist(place, s) for s in stops)), "stops": len(stops),
            "neighbours": [{"label": n["name"], "latitude": n["latitude"], "longitude": n["longitude"],
                            "radius_m": n["radius_m"], "still": _dist(place, n) < new + n["radius_m"]}
                           for n in overlapping],
            "points": _sample(stops)}


def spare_for(place: dict, neighbours: list[dict], stops: list[dict], subs: list[dict]) -> dict | None:
    """The size a place seen on many days needs, neighbour or not. None while the evidence is thin or the saving small."""
    inside = _inside(place, stops)
    days = len({s["from"][:10] for s in inside})
    if days < ALONE_MIN_DAYS:
        return None
    new = needed_m(place, inside, subs)
    if place["radius_m"] - new < SHRINK_MIN_M:
        return None
    return {"radius_m": place["radius_m"], "new_radius_m": new,
            "furthest_m": round(max(_dist(place, s) for s in inside)), "stops": len(inside), "days": days,
            "neighbours": [{"label": n["name"], "latitude": n["latitude"], "longitude": n["longitude"],
                            "radius_m": n["radius_m"], "still": _dist(place, n) < new + n["radius_m"]}
                           for n in neighbours if _dist(place, n) < place["radius_m"] + n["radius_m"]],
            "points": _sample(inside)}


def further_share(place: dict, new_m: int, visits: list[dict]) -> float:
    """Of the time in visits spent inside the circle, the share beyond ``new_m``. This is what stops do not show:
    walking about a park or a campus."""
    total = beyond = 0.0
    for v in visits:
        for a, b in zip(v["points"], v["points"][1:]):
            d = _dist(place, a)
            if d > place["radius_m"]:
                continue
            secs = min(_epoch(b["timestamp"]) - _epoch(a["timestamp"]), ALONE_MAX_GAP_SECS)
            total += secs
            beyond += secs if d > new_m else 0
    return beyond / total if total else 0.0


def scan_overlaps(conn, stops: dict, only: set[int] | None = None) -> dict:
    """The place_overlap finder: judged on the circles each place needs, not the ones it has."""
    every = _places(conn)
    live = {p["id"] for p in every}
    places = [p for p in every if only is None or p["id"] in only]
    visits = conn.execute("SELECT known_place_id AS place, arrived_at, departed_at FROM place_visits_cleaned "
                          "WHERE departed_at IS NOT NULL ORDER BY arrived_at").fetchall()
    moves: Counter = Counter()
    for a, b in zip(visits, visits[1:]):
        if a["place"] != b["place"] and _epoch(b["arrived_at"]) - _epoch(a["departed_at"]) <= OVERLAP_GAP_SECS:
            moves[frozenset((a["place"], b["place"]))] += 1

    needs: dict[int, int] = {}

    def need(p):
        if p["id"] not in needs:
            needs[p["id"]] = needed_m(p, stops.get(p["id"], []) + _open_visit_stops(conn, p["id"]),
                                      _place_circles(conn, p["id"]))
        return needs[p["id"]]

    by_key = {e["ref_key"]: e for e in _existing(conn, "place_overlap")}
    wanted, raised = set(), 0
    for i, a in enumerate(places):
        for b in places[i + 1:]:
            count = moves[frozenset((a["id"], b["id"]))]
            distance = _dist(a, b)
            if count < general.PLACE_OVERLAP_MIN_MOVES or distance >= a["radius_m"] + b["radius_m"]:
                continue
            overlap = need(a) + need(b) - distance
            if overlap <= OVERLAP_SLACK_M:
                continue
            first, second = sorted((a, b), key=lambda p: p["id"])
            key = f"{first['id']}|{second['id']}"
            wanted.add(key)
            payload = {"places": [{"id": p["id"], "name": p["name"], "latitude": p["latitude"],
                                   "longitude": p["longitude"], "radius_m": p["radius_m"], "needed_m": need(p)}
                                  for p in (first, second)],
                       "moves": count, "distance_m": round(distance), "overlap_m": round(overlap)}
            raised += _put(conn, "place_overlap", key, f"{first['name']} and {second['name']} may be one place",
                           payload, by_key.get(key))
    closed = _close(conn, [e["id"] for k, e in by_key.items() if e["status"] == STATUS_OPEN and k not in wanted
                           and _pair_in_scope([int(i) for i in k.split("|")], only, live)],
                    "merged, or no longer overlapping once cut to size")
    return {"overlaps": raised, "closed": closed}


def scan_radii(conn, stops: dict, only: set[int] | None = None) -> dict:
    """The place_radius finder."""
    places = _places(conn)
    live = {p["id"] for p in places}
    by_key = {e["ref_key"]: e for e in _existing(conn, "place_radius")}
    wanted, raised = set(), 0
    for place in places:
        if only is not None and place["id"] not in only:
            continue
        around = (place, [n for n in places if n["id"] != place["id"]],
                  stops.get(place["id"], []) + _open_visit_stops(conn, place["id"]), _place_circles(conn, place["id"]))
        fit = shrink_for(*around)
        if fit is None and (fit := spare_for(*around)) is not None:
            share = further_share(place, fit["new_radius_m"], _load_place(conn, place["id"])[1])
            fit = None if share > ALONE_MAX_FURTHER else {**fit, "further_pct": round(share * 100)}
        if fit is None:
            continue
        key = f"{place['id']}|{place['radius_m']}"
        wanted.add(key)
        raised += _put(conn, "place_radius", key, f"{place['name']} could be a smaller place",
                       {"known_place_id": place["id"], "place": place["name"], "latitude": place["latitude"],
                        "longitude": place["longitude"], "own_radius_m": place["own_radius_m"], **fit},
                       by_key.get(key))
    closed = _close(conn, [e["id"] for k, e in by_key.items() if e["status"] == STATUS_OPEN and k not in wanted
                           and _in_scope(int(k.split("|")[0]), only, live)], "no longer needed")
    return {"radii": raised, "closed": closed}


def pin_for(place: dict, neighbours: list[dict], stops: list[dict], subs: list[dict]) -> dict | None:
    """Where the pin belongs, if that is clearly somewhere else: the one spot holding most of the time here. The radius
    stays unless a stop or sub-place would fall outside the moved circle."""
    stops = _inside(place, stops)
    if not stops:
        return None
    spots = cluster_spots([{**s, "visit_id": 0} for s in stops], 1, 0)
    main = max(spots, key=lambda s: s["minutes"])
    share = sum(s["minutes"] for s in stops if _dist(main, s) <= CLUSTER_M) / sum(s["minutes"] for s in stops)
    move = _dist(place, main)
    if (move <= PIN_MIN_MOVE_M or share < PIN_MIN_SHARE or sum(_dist(main, s) <= CLUSTER_M for s in stops) < 2
            or any(_dist(main, n) <= PIN_NEIGHBOUR_M for n in neighbours)):
        return None
    need = max([_dist(main, s) + RADIUS_SPARE_M for s in stops] + [_dist(main, s) + s["radius_m"] for s in subs])
    return {"new_latitude": round(main["latitude"], 6), "new_longitude": round(main["longitude"], 6),
            "move_m": round(move), "share": min(100, round(share * 100)), "radius_m": place["radius_m"],
            "new_radius_m": max(place["radius_m"], 25 * math.ceil(need / 25)), "points": _sample(stops)}


def scan_pins(conn, stops: dict, only: set[int] | None = None) -> dict:
    """The place_pin finder. A dismissed pin is not raised again until the pin itself moves."""
    places = _places(conn)
    live = {p["id"] for p in places}
    by_key = {e["ref_key"]: e for e in _existing(conn, "place_pin")}
    wanted, raised = set(), 0
    for place in places:
        if only is not None and place["id"] not in only:
            continue
        fit = pin_for(place, [n for n in places if n["id"] != place["id"]],
                      stops.get(place["id"], []) + _open_visit_stops(conn, place["id"]),
                      _place_circles(conn, place["id"]))
        if fit is None:
            continue
        key = f"{place['id']}|{place['latitude']:.5f},{place['longitude']:.5f}"
        wanted.add(key)
        raised += _put(conn, "place_pin", key, f"{place['name']} may have its pin in the wrong spot",
                       {"known_place_id": place["id"], "place": place["name"], "latitude": place["latitude"],
                        "longitude": place["longitude"], "own_radius_m": place["own_radius_m"], **fit},
                       by_key.get(key))
    closed = _close(conn, [e["id"] for k, e in by_key.items() if e["status"] == STATUS_OPEN and k not in wanted
                           and _in_scope(int(k.split("|")[0]), only, live)], "no longer needed")
    return {"pins": raised, "closed": closed}


def scan(conn=None, only: set[int] | None = None) -> dict:
    """Run the sub-place and place finders, unless SUB_PLACE_SUGGESTIONS is off. ``only`` limits them to those places."""
    if general.SUB_PLACE_SUGGESTIONS != "on":
        return {"mode": "off"}

    def run(c):
        stops: dict = {}
        result = {"places": scan_places(c, stops, only)}
        result["overlaps"] = scan_overlaps(c, stops, only)
        result["radii"] = scan_radii(c, stops, only)
        result["pins"] = scan_pins(c, stops, only)
        from database.review import sub_place_duplicates
        result["duplicates"] = sub_place_duplicates.find(c, only)
        c.commit()
        return result

    if conn is not None:
        return run(conn)
    with get_conn() as c:
        return run(c)
