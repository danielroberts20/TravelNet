"""
database/review/sub_place_duplicates.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The ``duplicate_spot`` Location card: two sub-places of one place with the same, or nearly the same, name.

"merge" keeps the one with more visits, moves the other's visits, payment names and notes onto it, widens its circle to
cover both and archives the other. "rename_first" / "rename_second" rename one of them. "keep_both" closes the card for
good. All of them can be undone.
"""

import math
import re
from datetime import datetime, timezone
from itertools import combinations

from database.connection import to_iso_str
from database.review import sub_place_review as cards
from database.review import sub_place_scan as scanner
from database.review.queue import STATUS_OPEN
from database.review.registry import Conflict, Kind, register
from util import haversine_m

KIND = "duplicate_spot"
MAX_RADIUS_M = 200           # the most a circle can be made by naming a spot
TYPO_MIN_CHARS = 5           # shorter names differ by a letter too often ("Bar", "Bay")
TXN_TABLES = ("transaction_aliases", "transaction_annotations")
_CIRCLE = ("latitude", "longitude", "radius_m")


# --- which names are alike -------------------------------------------------------------------------------------------

def _words(name: str) -> list[str]:
    plain = re.sub(r"['\u2019`]", "", (name or "").lower())
    return [w for w in re.split(r"[\W_]+", plain) if w and w != "the"]


def _one_letter_apart(a: str, b: str) -> bool:
    if abs(len(a) - len(b)) > 1:
        return False
    i = 0
    while i < min(len(a), len(b)) and a[i] == b[i]:
        i += 1
    return a[i + 1:] == b[i + 1:] or a[i:] == b[i + 1:] or a[i + 1:] == b[i:]


def alike(a: str, b: str) -> bool:
    """The same name ignoring case, punctuation, spaces and "the", or one letter out. Numbers and single letters
    ("Bunk 22"/"Bunk 23", "Gate A"/"Gate B") must match."""
    wa, wb = _words(a), _words(b)
    x, y = "".join(wa), "".join(wb)
    if not x or not y:
        return False
    if x == y:
        return True
    if re.findall(r"\d+", x) != re.findall(r"\d+", y):
        return False
    if sorted(w for w in wa if len(w) == 1) != sorted(w for w in wb if len(w) == 1):
        return False
    return min(len(x), len(y)) >= TYPO_MIN_CHARS and _one_letter_apart(x, y)


# --- the finder ------------------------------------------------------------------------------------------------------

def find(conn, only: set[int] | None = None) -> dict:
    places = scanner._places(conn)
    live = {p["id"] for p in places}
    queued = scanner._existing(conn, KIND)
    by_key = {e["ref_key"]: e for e in queued}
    wanted: set[str] = set()
    raised = 0
    for place in places:
        if only is not None and place["id"] not in only:
            continue
        subs = [dict(r) for r in conn.execute(
            "SELECT id, name FROM sub_places WHERE known_place_id = ? AND archived_at IS NULL ORDER BY id", (place["id"],))]
        for a, b in combinations(subs, 2):
            if not alike(a["name"], b["name"]):
                continue
            key = f"{a['id']}|{b['id']}"
            wanted.add(key)
            raised += scanner._put(conn, KIND, key, f"Two spots called {a['name']} at {place['name']}",
                                   {"known_place_id": place["id"], "place": place["name"], "sub_place_ids": [a["id"], b["id"]],
                                    "names": [a["name"], b["name"]]}, by_key.get(key))
    closed = scanner._close(conn, [e["id"] for e in queued if e["status"] == STATUS_OPEN and e["ref_key"] not in wanted
                                   and scanner._in_scope(e["payload"].get("known_place_id"), only, live)],
                            "no longer alike")
    return {"raised": raised, "closed": closed}


# --- the card --------------------------------------------------------------------------------------------------------

def enclosing(a: dict, b: dict) -> dict | None:
    """The smallest circle covering both, or ``a``'s own if either has no position. None if it would be too big."""
    here = {k: a[k] for k in _CIRCLE}
    if b["latitude"] is None or b["longitude"] is None:
        return here
    if a["latitude"] is None or a["longitude"] is None:
        return {k: b[k] for k in _CIRCLE}
    apart = haversine_m(a["latitude"], a["longitude"], b["latitude"], b["longitude"])
    if apart + b["radius_m"] <= a["radius_m"]:
        return here
    if apart + a["radius_m"] <= b["radius_m"]:
        return {k: b[k] for k in _CIRCLE}
    radius = (apart + a["radius_m"] + b["radius_m"]) / 2
    if radius > MAX_RADIUS_M:
        return None
    along = (radius - a["radius_m"]) / apart
    return {"latitude": a["latitude"] + (b["latitude"] - a["latitude"]) * along,
            "longitude": a["longitude"] + (b["longitude"] - a["longitude"]) * along,
            "radius_m": math.ceil(radius + 0.5)}


def _sub(conn, sub_id: int) -> dict:
    row = conn.execute("SELECT * FROM sub_places WHERE id = ? AND archived_at IS NULL", (sub_id,)).fetchone()
    if row is None:
        raise Conflict("one of these sub-places is gone; scan again")
    return dict(row)


def _visits(conn, sub_id: int) -> int:
    return conn.execute("SELECT COUNT(DISTINCT visit_id) FROM visit_sub_places WHERE sub_place_id = ? "
                        "AND removed_at IS NULL", (sub_id,)).fetchone()[0]


def _tables(conn) -> list[str]:
    have = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    return [t for t in TXN_TABLES if t in have]


def _pair(conn, payload: dict) -> tuple[dict, dict]:
    """(keep, drop): the one with more visits is kept, the older if they tie."""
    a, b = (_sub(conn, i) for i in payload["sub_place_ids"])
    return (b, a) if _visits(conn, b["id"]) > _visits(conn, a["id"]) else (a, b)


def explain(conn, item: dict) -> dict:
    p = item["payload"]
    subs = [_sub(conn, i) for i in p["sub_place_ids"]]
    keep, drop = _pair(conn, p)
    labels = {s["id"]: f"{s['name']} ({letter})" for s, letter in zip(subs, "AB")}
    payments = sum(conn.execute(f"SELECT COUNT(*) FROM {t} WHERE sub_place_id = ?", (drop["id"],)).fetchone()[0]
                   for t in _tables(conn))
    rows = [[labels[s["id"]], f"{_visits(conn, s['id'])} visit(s), radius {s['radius_m']} m"] for s in subs]
    placed = [s for s in subs if s["latitude"] is not None and s["longitude"] is not None]
    if len(placed) == 2:
        apart = haversine_m(*(s[k] for s in placed for k in ("latitude", "longitude")))
        rows.append(["Distance apart", f"{apart:.0f} m"])
    circles = [cards._circle(s, labels[s["id"]]) for s in placed]
    merged = enclosing(keep, drop)
    if merged is None:
        rows.append(["Merged circle", f"too far apart; stays at {keep['radius_m']} m"])
    elif placed:
        circles.append(cards._circle(merged, "Merged", "proposed"))
        others = [s for s in cards._place_subs(conn, p["known_place_id"]) if s["id"] not in p["sub_place_ids"]]
        overlapped = [s for s in others
                      if haversine_m(s["latitude"], s["longitude"], merged["latitude"], merged["longitude"])
                      < s["radius_m"] + merged["radius_m"]]
        rows.append(["Merged circle", f"{merged['radius_m']} m"])
        rows.append(["It would overlap", ", ".join(s["name"] for s in overlapped) or "nothing"])
        circles += [cards._circle(s, s["name"]) for s in others]
    moving = f"{_visits(conn, drop['id'])} visit(s) and {payments} payment name(s)"
    actions = [{"id": "merge", "label": "Merge", "reversible": True, "needs": [], "defaults": {},
                "consequence": f"Keeps {labels[keep['id']]}, moves {moving} onto it and archives the other. Undo splits them again."}]
    for action, s in zip(("rename_first", "rename_second"), subs):
        actions.append({"id": action, "label": f"Rename {labels[s['id']][-3:]}", "reversible": True, "needs": ["name"],
                        "defaults": {}, "consequence": f"Gives {labels[s['id']]} a different name. Undo restores it."})
    actions.append({"id": "keep_both", "label": "Keep both", "reversible": True, "needs": [], "defaults": {},
                    "consequence": "They are different spots. This pair is never raised again."})
    return cards._explanation(
        KIND, f"Two spots at {p['place']} are both called {keep['name']}." if subs[0]["name"] == subs[1]["name"]
        else f"{subs[0]['name']} and {subs[1]['name']} at {p['place']} may be the same spot.",
        "Their names match, so visits may be split between them.", rows,
        actions + cards._generic_actions([])[1:],          # snooze and ask later; "keep both" is the dismissal
        {"action": "merge", "confidence": "medium", "code": "same_name",
         "reason": "Check the map: merge them only if they are one spot.", "params": {}},
        [{"label": "Open place", "to": f"/location/places?place={p['known_place_id']}"}],
        {"circles": circles, "points": []})


# --- answers ---------------------------------------------------------------------------------------------------------

def _now() -> str:
    return to_iso_str(datetime.now(timezone.utc))


def _done(status: str, resolution: str, ledger: dict, place_id: int | None = None) -> dict:
    out = {"close": (status, resolution), "before": {}, "after": {}, "ledger": ledger}
    if place_id is not None:
        out["after_commit"] = cards._rescan_place(place_id)
    return out


def _merge(conn, p: dict) -> dict:
    keep, drop = _pair(conn, p)
    moved, removed = [], []
    for r in conn.execute("SELECT id, visit_id, arrived_at FROM visit_sub_places WHERE sub_place_id = ? "
                          "AND removed_at IS NULL", (drop["id"],)).fetchall():
        clash = conn.execute("SELECT 1 FROM visit_sub_places WHERE visit_id = ? AND sub_place_id = ? "
                             "AND COALESCE(arrived_at, '') = COALESCE(?, '')", (r["visit_id"], keep["id"], r["arrived_at"])).fetchone()
        if clash:        # the kept one already has this stretch
            conn.execute("UPDATE visit_sub_places SET removed_at = ?, removed_reason = 'rescan' WHERE id = ?", (_now(), r["id"]))
            removed.append(r["id"])
        else:
            conn.execute("UPDATE visit_sub_places SET sub_place_id = ? WHERE id = ?", (keep["id"], r["id"]))
            moved.append(r["id"])
    txns = {}
    for t in _tables(conn):
        txns[t] = [r[0] for r in conn.execute(f"SELECT rowid FROM {t} WHERE sub_place_id = ?", (drop["id"],))]
        conn.execute(f"UPDATE {t} SET sub_place_id = ? WHERE sub_place_id = ?", (keep["id"], drop["id"]))

    new = dict(keep)
    new.update(enclosing(keep, drop) or {})
    if drop["notes"] and drop["notes"] != keep["notes"]:
        new["notes"] = "\n".join(n for n in (keep["notes"], drop["notes"]) if n)
    for field in ("wifi_ssid", "type_id"):
        new[field] = keep[field] or drop[field]
    changed = [k for k in (*_CIRCLE, "notes", "wifi_ssid", "type_id") if new[k] != keep[k]]
    if changed:
        conn.execute(f"UPDATE sub_places SET {', '.join(f'{k} = ?' for k in changed)} WHERE id = ?",
                     (*(new[k] for k in changed), keep["id"]))
    conn.execute("UPDATE sub_places SET archived_at = ? WHERE id = ?", (_now(), drop["id"]))
    return _done("resolved", f"merged into {keep['name']}",
                 {"keep": keep["id"], "drop": drop["id"], "rows_moved": moved, "rows_removed": removed, "txns": txns,
                  "old": {k: keep[k] for k in changed}, "new": {k: new[k] for k in changed}}, p["known_place_id"])


def apply(conn, item: dict, action: str, params: dict, ctx: dict) -> dict | None:
    p = item["payload"]
    if action == "merge":
        return _merge(conn, p)
    if action == "keep_both":
        return _done("dismissed", "separate spots", {"kept": p["sub_place_ids"]})
    if action not in ("rename_first", "rename_second"):
        return None
    index = 0 if action == "rename_first" else 1
    sub = _sub(conn, p["sub_place_ids"][index])
    other = _sub(conn, p["sub_place_ids"][1 - index])
    name = str(params.get("name") or "").strip()
    if not name or len(name) > 80:
        raise ValueError("give the spot a name of up to 80 characters")
    if alike(name, other["name"]):
        raise ValueError(f"that is still too close to {other['name']}")
    conn.execute("UPDATE sub_places SET name = ? WHERE id = ?", (name, sub["id"]))
    return _done("resolved", f"renamed to {name}", {"renamed": sub["id"], "old_name": sub["name"], "new_name": name})


def undo(conn, item: dict, action_row: dict):
    ledger = action_row["after"]["ledger"]
    if "kept" in ledger:
        return None
    if "renamed" in ledger:
        if _sub(conn, ledger["renamed"])["name"] != ledger["new_name"]:
            raise Conflict("the name has changed since; set it on the Places page instead")
        conn.execute("UPDATE sub_places SET name = ? WHERE id = ?", (ledger["old_name"], ledger["renamed"]))
        return None
    keep, drop = ledger["keep"], ledger["drop"]
    now = _sub(conn, keep)
    if any(now[k] != v for k, v in ledger["new"].items()):
        raise Conflict("the kept sub-place has changed since; edit it on the Places page instead")
    if ledger["old"]:
        conn.execute(f"UPDATE sub_places SET {', '.join(f'{k} = ?' for k in ledger['old'])} WHERE id = ?",
                     (*ledger["old"].values(), keep))
    conn.execute("UPDATE sub_places SET archived_at = NULL WHERE id = ?", (drop,))
    for row_id in ledger["rows_moved"]:
        conn.execute("UPDATE visit_sub_places SET sub_place_id = ? WHERE id = ? AND sub_place_id = ?", (drop, row_id, keep))
    for row_id in ledger["rows_removed"]:
        conn.execute("UPDATE visit_sub_places SET removed_at = NULL, removed_reason = NULL WHERE id = ?", (row_id,))
    for t, ids in ledger["txns"].items():
        for rowid in ids:
            conn.execute(f"UPDATE {t} SET sub_place_id = ? WHERE rowid = ? AND sub_place_id = ?", (drop, rowid, keep))
    return cards._rescan_place(item["payload"]["known_place_id"])


register(cards.DOMAIN, KIND, Kind(explain=explain, apply=apply, undo=undo))
