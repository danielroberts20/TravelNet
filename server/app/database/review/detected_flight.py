"""
database/review/detected_flight.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
A flight seen in the location track is asked about here, and is written to the flights table only when the owner says so.

A move that fully matches a recorded flight raises nothing. A partial match (another departure city, a long delay)
offers to replace that entry. A card in any state covers its stretch of time, so a rejected move is not raised again.
"""

import json
import logging
from dataclasses import asdict
from datetime import datetime, timedelta, timezone as dt_timezone
from zoneinfo import ZoneInfo

from database.connection import get_conn
from database.flights import detect
from database.flights.airports import airport, build_record, nearest_airport
from database.review.location_review import _hash
from database.review.queue import table as queue
from database.review.registry import Conflict, Kind, register

logger = logging.getLogger(__name__)

DOMAIN, KIND, VERSION = "location", "detected_flight", 1
CARD_SLACK_SECS = 1800
ANSWERS = ("add_flight", "edit_flight", "replace_entry", "not_a_flight")
LOCATION_DAILY = "ML Location Daily/ML Location Daily"
_COLUMNS = ("origin_iata", "destination_iata", "origin_city", "destination_city", "origin_country",
            "destination_country", "departed_at", "arrived_at", "duration_mins", "distance_km", "airline",
            "flight_number", "seat_class", "notes", "source")


# ── finding ─────────────────────────────────────────────────────────────────────────────────────────────────────────

def close_matched(conn) -> int:
    """Close open cards whose flight is now on record (added by hand since the card was raised)."""
    closed = 0
    rows = conn.execute("SELECT id, payload FROM review_queue WHERE domain = ? AND kind = ? AND status = 'open'",
                        (DOMAIN, KIND)).fetchall()
    for item_id, payload in ((r[0], r[1]) for r in rows):
        if detect.match(conn, json.loads(payload))[0] == "full":
            conn.execute("UPDATE review_queue SET status = 'resolved', resolution = 'matches a recorded flight', "
                         "resolved_at = ?, resolved_by = 'auto' WHERE id = ?", (detect.iso(_now()), item_id))
            closed += 1
    return closed


def _now() -> float:
    return datetime.now(dt_timezone.utc).timestamp()


def scan(conn=None, since: str | None = None) -> dict:
    """Raise a card for each plane-speed move since ``since`` that no flight and no earlier card accounts for."""
    if conn is None:
        with get_conn() as c:
            return scan(c, since)
    closed = close_matched(conn)
    covered = [(detect.epoch(r[0]), detect.epoch(r[1])) for r in conn.execute(
        "SELECT json_extract(payload, '$.start_ts'), json_extract(payload, '$.end_ts') FROM review_queue "
        "WHERE domain = ? AND kind = ?", (DOMAIN, KIND))]
    found = detect.find_moves(conn, since)
    matched = raised = 0
    for move in found:
        if detect.match(conn, move)[0] == "full":
            matched += 1
            continue
        start, end = detect.epoch(move["start_ts"]), detect.epoch(move["end_ts"])
        if any(start < b + CARD_SLACK_SECS and a < end + CARD_SLACK_SECS for a, b in covered):
            continue
        item = queue.add(DOMAIN, KIND, move["start_ts"], _title(move), move, conn=conn)
        if item is None:
            continue
        raised += 1
        covered.append((start, end))
        try:
            from database.review import service
            service.annotate(conn, item)
        except Exception:
            logger.warning("Could not explain review item %s", item, exc_info=True)
    return {"found": len(found), "matched": matched, "raised": raised, "closed": closed}


# ── the card ────────────────────────────────────────────────────────────────────────────────────────────────────────

def _guess(move: dict, end: str) -> dict | None:
    return nearest_airport(move[f"{end}_lat"], move[f"{end}_lon"])


def _local(ts: str, port: dict | None) -> datetime:
    return datetime.fromtimestamp(detect.epoch(ts), ZoneInfo(port["tz"]) if port else dt_timezone.utc)


def _shown(ts: str, port: dict | None) -> str:
    when = _local(ts, port)
    return f"{when.day} {when:%b %Y %H:%M}" + ("" if port else " UTC")


def _place(port: dict | None) -> str:
    return f"{port['city']} ({port['iata']})" if port else "an unknown place"


def _title(move: dict) -> str:
    o, d = _guess(move, "start"), _guess(move, "end")
    when = _local(move["start_ts"], o)
    return f"Flight on {when.day} {when:%b}: {o['city'] if o else '?'} to {d['city'] if d else '?'}?"


def _form(move: dict, entry: dict | None) -> dict:
    """What the Fix details form starts with: the track's airports and local times, plus the entry's own details when
    it is the same route."""
    o, d = _guess(move, "start"), _guess(move, "end")
    form = {"origin_iata": o["iata"] if o else "", "destination_iata": d["iata"] if d else "",
            "departed_at": _local(move["start_ts"], o).strftime("%Y-%m-%dT%H:%M"),
            "arrived_at": _local(move["end_ts"], d).strftime("%Y-%m-%dT%H:%M"),
            "airline": "", "flight_number": ""}
    if entry and (entry["origin_iata"], entry["destination_iata"]) == (form["origin_iata"], form["destination_iata"]):
        form.update(airline=entry["airline"] or "", flight_number=entry["flight_number"] or "")
    return form


def _action(action_id: str, label: str, consequence: str, needs=(), defaults=None) -> dict:
    return {"id": action_id, "label": label, "reversible": True, "needs": list(needs), "defaults": defaults or {},
            "consequence": consequence}


def _later() -> list[dict]:
    return [{**_action("snooze", "Snooze", "Hides it for a day or a week. It returns by itself.", ["until"],
                       {"until": "7d"}), "untils": ["1d", "7d"]},
            _action("ask_later", "Ask me later", "Moves it to the bottom of the list without deciding.")]


def explain(conn, item: dict) -> dict:
    if item["status"] != "open" and item.get("explanation"):
        return item["explanation"]        # an answered card keeps what was asked
    move = item["payload"]
    o, d = _guess(move, "start"), _guess(move, "end")
    kind, entry = detect.match(conn, move)
    if kind == "full":
        entry = None
    minutes = round((detect.epoch(move["end_ts"]) - detect.epoch(move["start_ts"])) / 60)
    rows = [["From", _place(o)], ["Left", _shown(move["start_ts"], o)],
            ["To", _place(d)], ["Landed", _shown(move["end_ts"], d)]]
    form = _form(move, entry)
    guessed = o is not None and d is not None
    reason = f"The GPS moved {move['distance_km']:,.0f} km in {minutes // 60} h {minutes % 60} min."
    if entry:
        eo, ed = airport(entry["origin_iata"]), airport(entry["destination_iata"])
        route = f"{entry['origin_iata']} to {entry['destination_iata']}"
        rows += [["Your entry", route + (f", {entry['flight_number']}" if entry["flight_number"] else "")],
                 ["Entry left", _shown(entry["departed_at"], eo)], ["Entry landed", _shown(entry["arrived_at"], ed)]]
        headline = f"Is this your {route} flight?"
        cause = {"code": "partial_match", "text": "A flight you recorded agrees with only part of this."}
        actions = [_action("replace_entry", "Same trip, replace my entry", "Rewrites your entry with these details. "
                           "Reversible.", ["flight"], form)]
        if guessed:
            actions.append(_action("add_flight", "Separate flight, add it", "Adds a second flight. Reversible."))
        actions.append(_action("edit_flight", "Separate flight, fix details", "Adds a second flight. Reversible.",
                               ["flight"], _form(move, None)))
        actions.append(_action("not_a_flight", "Not a flight", "Your entry stays as it is."))
        suggestion = {"action": None, "confidence": "low", "code": "partial_match", "reason": "", "params": {}}
    else:
        headline = f"Did you fly from {_place(o)} to {_place(d)}?"
        cause = {"code": "plane_speed", "text": "Only a flight moves that fast. The airports are the nearest to each end."}
        actions = [_action("add_flight", "Yes, add it", "Adds the flight. Reversible.")] if guessed else []
        actions += [_action("edit_flight", "Fix details", "Adds the flight with your details. Reversible.", ["flight"], form),
                    _action("not_a_flight", "Not a flight", "Nothing is added, and it is not asked again.")]
        suggestion = {"action": "add_flight" if guessed else None, "confidence": "medium" if guessed else "low",
                      "code": "plane_speed", "reason": "", "params": {}}
    track = move.get("track") or [[move["start_lat"], move["start_lon"]], [move["end_lat"], move["end_lon"]]]
    ex = {"version": VERSION, "type": KIND, "headline": headline, "reason": reason, "cause": cause,
          "evidence": {"table": {"columns": ["", ""], "rows": rows}, "diff": None, "more": {"api": {}, "manual": {}},
                       "truncated": 0},
          "context": {}, "account": None, "scope": {"source": "location", "currency": None},
          "actions": actions + _later(), "suggestion": suggestion, "severity": None,
          "group_key": f"{KIND}|{cause['code']}", "links": [],
          "map": {"circles": [], "track": track, "open": True,
                  "points": [track[0] + ["Left"], track[-1] + ["Landed"]]}}
    ex["hash"] = _hash(ex)
    return ex


# ── answering ───────────────────────────────────────────────────────────────────────────────────────────────────────

def _row(conn, flight_id: int) -> dict | None:
    row = conn.execute(f"SELECT {', '.join(_COLUMNS)} FROM flights WHERE id = ?", (flight_id,)).fetchone()
    return dict(zip(_COLUMNS, row)) if row else None


def _rerun_location_models(*departed: str):
    """A callable that recalculates the location models from the day before the earliest of these departures."""
    since = (datetime.fromtimestamp(min(detect.epoch(t) for t in departed), dt_timezone.utc) - timedelta(days=1)).date()

    def run() -> None:
        try:
            from prefect.deployments import run_deployment
            run_deployment(LOCATION_DAILY, parameters={"since": since.isoformat()}, timeout=0)
        except Exception:
            logger.warning("Could not start the location rerun from %s", since, exc_info=True)
    return run


def apply(conn, item: dict, action: str, params: dict, ctx: dict) -> dict | None:
    if action not in ANSWERS:
        return None
    if action == "not_a_flight":
        return {"close": ("dismissed", "not a flight")}
    move = item["payload"]
    kind, entry = detect.match(conn, move)
    if kind == "full":
        raise ValueError("this flight is already recorded")
    if action == "add_flight":
        o, d = _guess(move, "start"), _guess(move, "end")
        if not o or not d:
            raise ValueError("pick the airports with Fix details")
        record = build_record(o["iata"], d["iata"], move["start_ts"], move["end_ts"], source="detected")
    else:
        missing = [k for k in ("origin_iata", "destination_iata", "departed_at", "arrived_at")
                   if not str(params.get(k) or "").strip()]
        if missing:
            raise ValueError(f"fill in {', '.join(missing)}")
        extra = {k: str(params.get(k) or "").strip()[:80] for k in ("airline", "flight_number")}
        if action == "replace_entry" and entry:
            extra.update(seat_class=entry["seat_class"], notes=entry["notes"])
        record = build_record(params["origin_iata"], params["destination_iata"], params["departed_at"],
                              params["arrived_at"], source="detected", **extra)
    if record.duration_mins <= 0:
        raise ValueError("the landing time must be after the departure time")
    new = {k: asdict(record)[k] for k in _COLUMNS}
    same = conn.execute("SELECT id FROM flights WHERE origin_iata = ? AND destination_iata = ? AND departed_at = ?",
                        (record.origin_iata, record.destination_iata, record.departed_at)).fetchone()

    snapshot = None
    if action == "replace_entry":
        if not entry:
            raise ValueError("the entry to replace is no longer there")
        if same and same[0] != entry["id"]:
            raise ValueError("that flight is already recorded")
        old = _row(conn, entry["id"])
        snapshot = ctx["snapshot"]() if ctx.get("snapshot") else None       # before the first write
        conn.execute(f"UPDATE flights SET {', '.join(f'{c} = ?' for c in _COLUMNS)} WHERE id = ?",
                     [new[c] for c in _COLUMNS] + [entry["id"]])
        ledger = {"table": "flights", "did": "replaced", "id": entry["id"], "old": old, "new": new}
        rerun = _rerun_location_models(record.departed_at, old["departed_at"])
    else:
        if same:
            raise ValueError("that flight is already recorded")
        flight_id = conn.execute(f"INSERT INTO flights ({', '.join(_COLUMNS)}) VALUES "
                                 f"({', '.join('?' * len(_COLUMNS))})", [new[c] for c in _COLUMNS]).lastrowid
        ledger = {"table": "flights", "did": "added", "id": flight_id, "new": new}
        rerun = _rerun_location_models(record.departed_at)
    return {"close": ("resolved", f"{record.origin_iata} to {record.destination_iata}"), "ledger": ledger,
            "snapshot": str(snapshot) if snapshot else None, "after_commit": rerun}


def undo(conn, item: dict, action_row: dict):
    led = (action_row.get("after") or {}).get("ledger") or {}
    if led.get("table") != "flights":
        return None
    if _row(conn, led["id"]) != led["new"]:
        raise Conflict("that flight has changed since, so it was left as it is")
    if led["did"] == "added":
        conn.execute("DELETE FROM flights WHERE id = ?", (led["id"],))
        return _rerun_location_models(led["new"]["departed_at"])
    old = led["old"]
    conn.execute(f"UPDATE flights SET {', '.join(f'{c} = ?' for c in _COLUMNS)} WHERE id = ?",
                 [old[c] for c in _COLUMNS] + [led["id"]])
    return _rerun_location_models(led["new"]["departed_at"], old["departed_at"])


register(DOMAIN, KIND, Kind(explain=explain, apply=apply, undo=undo))
