"""
database/review/ml_journey_mode.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The location ``ml_journey_mode`` kind: how did you travel on this journey?

A few journeys a week are asked about (the first time, a larger batch from the last month), preferring those the speed
rules are unsure of and those unlike the ones already asked. A transport payment on the same day pre-selects an answer
(matched on the day only, never the time). Each answer is a row in ``ml_labels``, put on the journey by
ml/features/journeys.py; Undo supersedes it. A card is matched to its journey by overlapping time, so it survives a
rebuild that moves the start.

The travel log labels any journey through the same card: ``label`` finds or raises it and answers it, also when it was
answered before. Cards raised that way do not count towards the weekly cap.
"""

import hashlib
import json
import math
from datetime import datetime, timedelta, timezone

from config.editable import get_value
from database.review import service
from database.review.queue import table as queue
from database.review.registry import Kind, register
from ml.features import journeys
from ml.features.common import Days, Places, epoch, iso

KIND = journeys.KIND
DOMAIN = "location"
VERSION = 1
FIRST_BATCH = 20              # one larger batch when the kind is new, while the last month is still remembered
FIRST_BATCH_DAYS = 30
WEEKLY_DAYS = 14              # after that, only journeys this recent
MAX_TRACK_POINTS = 300
ANSWERS = (("walk", "Walk"), ("run", "Run"), ("cycle", "Cycle"), ("car", "Car or taxi"), ("bus", "Bus"),
           ("train", "Train, tram or tube"), ("boat", "Boat or ferry"), ("flight", "Flight"),
           ("mixed", "More than one"), ("not_a_journey", "Not a journey"))
LABELS = dict(ANSWERS)
# What "More than one" can be made of.
MIXABLE = [(value, label) for value, label in ANSWERS if value not in ("mixed", "not_a_journey")]
UNSURE = {"unknown": 1.0, "road": 0.8, "cycle": 0.6, "run": 0.6, "walk": 0.2}
# What a transport payment says, by sub-category. Anything else (tolls aside, a repair) says nothing about one journey.
PAID_BY = {"Ride-share": ("car",), "Parking": ("car",), "Fuel": ("car",), "Car Hire": ("car",),
           "Public Transport": ("bus", "train"), "Intercity Bus & Train": ("bus", "train")}
SPEED_WORDS = {"walk": "Speed suggests walking.", "run": "Speed suggests running.", "cycle": "Speed suggests cycling.",
               "road": "Speed suggests a vehicle.", "unknown": "Speed alone does not settle it."}


def _segment(conn, payload: dict) -> dict | None:
    """The journey as it is now that the card's time range matches."""
    rows = conn.execute("SELECT * FROM ml_location_segments WHERE start_ts < ? AND end_ts > ?",
                        (payload["end_ts"], payload["start_ts"])).fetchall()
    scored = [(journeys.same_journey(payload["start_ts"], payload["end_ts"], r["start_ts"], r["end_ts"]), r["id"], r)
              for r in rows]
    best = max(scored, default=None, key=lambda s: s[:2])
    return dict(best[2]) if best and best[0] else None


def local_time(days: Days, ts: str) -> datetime:
    t = epoch(ts)
    offset = days.ctx(days.date_of(t))["utc_offset"]
    sign = -1 if offset.startswith("-") else 1
    hours, minutes = offset.lstrip("+-").split(":")
    return datetime.fromtimestamp(t, timezone.utc) + sign * timedelta(hours=int(hours), minutes=int(minutes))


def _when(local: datetime) -> str:
    return f"{local:%a} {local.day} {local:%b} at {local:%H:%M}"


def _size(segment: dict) -> tuple[str, str]:
    metres = segment["distance_m"] or 0
    return f"{metres / 1000:.1f} km", f"{round(segment['duration_mins'] or 0)} min"


def _title(days: Days, segment: dict) -> str:
    km, mins = _size(segment)
    return f"How did you travel on {_when(local_time(days, segment['start_ts']))}? ({km}, {mins})"


def _payments(conn, days: Days, segment: dict) -> list[dict]:
    """Transport spending on the journey's local day."""
    day = days.date_of(epoch(segment["start_ts"]))
    start, end = days.bounds(day)
    rows = conn.execute("""
        SELECT COALESCE(NULLIF(merchant, ''), description) AS who, sub_category FROM transactions
        WHERE category = 'Transportation' AND amount < 0 AND COALESCE(state, '') != 'REVERTED'
          AND COALESCE(is_internal, 0) = 0 AND substr(replace(timestamp, ' ', 'T'), 1, 19) >= ?
          AND substr(replace(timestamp, ' ', 'T'), 1, 19) < ?
        ORDER BY who
    """, (iso(start)[:19], iso(end)[:19])).fetchall()
    return [{"who": r[0] or "unnamed", "sub_category": r[1]} for r in rows if r[1] in PAID_BY]


def place_name(conn, places: Places, point: dict) -> str | None:
    place_id = places.pinned(point) or places.nearest(point)
    if place_id is None:
        return None
    row = conn.execute("SELECT label FROM known_places WHERE id = ?", (place_id,)).fetchone()
    return row[0] if row else None


def _thin(track: list[dict]) -> list[list[float]]:
    step = max(1, math.ceil(len(track) / MAX_TRACK_POINTS))
    points = track[::step] + ([track[-1]] if track and (len(track) - 1) % step else [])
    return [[round(p["latitude"], 5), round(p["longitude"], 5)] for p in points]


def _generic() -> list[dict]:
    return [{"id": "snooze", "label": "Snooze", "reversible": True, "needs": ["until"], "defaults": {"until": "7d"},
             "untils": ["1d", "7d"], "consequence": "Hides it for a day or a week. It returns by itself."},
            {"id": "ask_later", "label": "Ask me later", "reversible": True, "needs": [], "defaults": {},
             "consequence": "Moves it to the bottom of the list without deciding."}]


def _answers(highlight: set[str]) -> list[dict]:
    """``chip`` actions are drawn as a row of small buttons: one tap each, except "More than one", which first asks which
    ones (``needs`` modes, ticked from ``options``)."""
    out = [{"id": f"mode_{value}", "label": label, "chip": True, "highlight": value in highlight, "reversible": True,
            "needs": [], "defaults": {}, "consequence": ""} for value, label in ANSWERS]
    for action in out:
        if action["id"] == "mode_mixed":
            action.update(needs=["modes"], options=[list(pair) for pair in MIXABLE])
    return out


def _mixed_modes(params: dict) -> list[str]:
    """The ticked modes, in the order of the buttons."""
    ticked = params.get("modes")
    if not isinstance(ticked, list) or any(m not in dict(MIXABLE) for m in ticked):
        raise ValueError("tick the ways you travelled")
    modes = [value for value, _ in MIXABLE if value in ticked]
    if len(modes) < 2:
        raise ValueError("tick at least two ways you travelled")
    return modes


def _hash(ex: dict) -> str:
    keys = ("headline", "reason", "evidence", "actions", "suggestion", "links", "map")
    return hashlib.sha1(json.dumps({k: ex.get(k) for k in keys}, sort_keys=True, default=str).encode()).hexdigest()[:16]


def _explanation(headline, reason, cause, rows, actions, suggestion, map_) -> dict:
    ex = {"version": VERSION, "type": KIND, "headline": headline, "reason": reason, "cause": cause,
          "evidence": {"table": {"columns": ["", ""], "rows": rows}, "diff": None, "more": {"api": {}, "manual": {}},
                       "truncated": 0},
          "context": {}, "account": None, "scope": {"source": "location", "currency": None},
          "actions": actions, "suggestion": suggestion, "severity": None,
          "group_key": f"{KIND}|{suggestion['code']}", "links": [], "map": map_}
    ex["hash"] = _hash(ex)
    return ex


def explain(conn, item: dict) -> dict:
    if item["status"] != "open" and item.get("explanation"):
        return item["explanation"]        # an answered card keeps what was asked
    segment = _segment(conn, item["payload"])
    if segment is None:
        return _explanation(
            "This journey is no longer there.", "Newer or corrected location data split the track differently.",
            None, [], [{"id": "dismiss", "label": "Dismiss with a reason", "reversible": True, "needs": ["reason"],
                        "defaults": {}, "reasons": ["known_quirk", "other"], "consequence": "Closes this item. Reversible."},
                       *_generic()],
            {"action": "dismiss", "confidence": "high", "code": "gone", "reason": "There is nothing left to answer.",
             "params": {"reason": "known_quirk"}}, None)
    days, places = Days(conn), Places(conn)
    track = journeys.load_track(conn, segment["start_ts"], iso(epoch(segment["end_ts"]) + 1))
    found = json.loads(segment["features_json"] or "{}")
    guess = found.get("rule_mode", "unknown")
    km, mins = _size(segment)

    rows = [["When", _when(local_time(days, segment["start_ts"]))], ["Distance", km], ["Time", mins]]
    if found.get("p90_kph") is not None:
        rows += [["Average speed", f"{found['mean_kph']:.0f} km/h"], ["Fast stretches", f"{found['p90_kph']:.0f} km/h"]]
    if track:
        for label, point in (("From", track[0]), ("To", track[-1])):
            name = place_name(conn, places, point)
            if name:
                rows.append([label, name])

    payments = _payments(conn, days, segment) if guess not in ("walk", "run") else []
    modes = {m for p in payments for m in PAID_BY[p["sub_category"]]}
    if payments:
        rows.append(["Paid that day", ", ".join(sorted({f"{p['who']} ({p['sub_category']})" for p in payments}))])
    if len(modes) == 1:
        mode = next(iter(modes))
        suggestion = {"action": f"mode_{mode}", "confidence": "medium", "code": "paid",
                      "reason": "A transport payment that day points to this.", "params": {}}
    else:
        suggestion = {"action": None, "confidence": "low", "code": "no_payment_clue", "reason": "", "params": {}}

    points = _thin(track)
    map_ = None
    if points:
        map_ = {"circles": [], "track": points, "open": True,
                "points": [points[0] + ["Start"], points[-1] + ["End"]]}
    return _explanation(f"How did you travel on {_when(local_time(days, segment['start_ts']))}?",
                        f"{km} in {mins}. {SPEED_WORDS.get(guess, SPEED_WORDS['unknown'])}", None, rows,
                        _answers(modes if len(modes) > 1 else set()) + _generic(), suggestion, map_)


def _shape(segment: dict) -> tuple[float, float, float]:
    found = json.loads(segment["features_json"] or "{}")
    return (math.log10(max(segment["distance_m"] or 0, 1)), math.log10(max(found.get("p90_kph") or 0, 1)),
            math.log10(max(segment["duration_mins"] or 0, 1)))


def choose(candidates: list[dict], asked: list[dict], room: int) -> list[dict]:
    """Up to ``room`` journeys, each the one that is both least sure and least like those already asked about."""
    seen = [_shape(s) for s in asked]
    left, chosen = list(candidates), []
    while left and len(chosen) < room:
        def score(s):
            shape = _shape(s)
            apart = min((math.dist(shape, other) for other in seen), default=1.0)
            guess = json.loads(s["features_json"] or "{}").get("rule_mode", s["mode"])
            return UNSURE.get(guess, 0.5) + min(apart, 1.5), s["start_ts"]
        best = max(left, key=score)
        left.remove(best)
        chosen.append(best)
        seen.append(_shape(best))
    return chosen


def raise_cards(conn, now: datetime | None = None) -> int:
    """Raise cards within the weekly cap (a cap of 0 raises none) and keep the open ones up to date. Commits."""
    now = now or datetime.now(timezone.utc)
    cap = int(get_value("LOC_JOURNEY_CARDS_PER_WEEK", 5))
    items = [dict(r) for r in conn.execute(
        "SELECT id, status, payload, created_at FROM review_queue WHERE domain = ? AND kind = ?", (DOMAIN, KIND))]
    days, touched, asked = Days(conn), [], []
    for item in items:
        item["payload"] = json.loads(item["payload"])
        segment = _segment(conn, item["payload"])
        if segment:
            asked.append(segment)
            if item["status"] == "open":
                queue.refresh(item["id"], _title(days, segment),
                              {**item["payload"], "start_ts": segment["start_ts"], "end_ts": segment["end_ts"]}, conn)
        if item["status"] == "open":
            touched.append(item["id"])

    week_ago = iso((now - timedelta(days=7)).timestamp())
    ours = [i for i in items if not i["payload"].get("from_log")]      # the owner's own do not use up the cap
    room = cap - sum(i["created_at"] >= week_ago for i in ours)
    back = WEEKLY_DAYS
    if not ours and cap > 0:
        room, back = FIRST_BATCH, FIRST_BATCH_DAYS
    candidates = []
    for r in conn.execute("SELECT * FROM ml_location_segments WHERE source != 'label' AND mode != 'flight' AND start_ts >= ?",
                          (iso((now - timedelta(days=back)).timestamp()),)):
        if not any(r["start_ts"] < i["payload"]["end_ts"] and i["payload"]["start_ts"] < r["end_ts"] for i in items):
            candidates.append(dict(r))
    raised = 0
    for segment in choose(candidates, asked, max(room, 0)):
        item_id = queue.add(DOMAIN, KIND, segment["start_ts"], _title(days, segment),
                            {"start_ts": segment["start_ts"], "end_ts": segment["end_ts"]}, conn=conn)
        if item_id:
            raised += 1
            touched.append(item_id)
    conn.commit()
    for item_id in touched:
        service.annotate(conn, item_id)
    return raised


def mixed_modes_of(conn, segment: dict) -> list[str] | None:
    """What the newest live "More than one" answer for this journey was made of."""
    for start_ts, end_ts, detail in conn.execute(
            "SELECT start_ts, end_ts, detail_json FROM ml_labels WHERE kind = ? AND value = 'mixed' "
            "AND superseded_by IS NULL ORDER BY id DESC", (KIND,)):
        if journeys.same_journey(segment["start_ts"], segment["end_ts"], start_ts, end_ts):
            return json.loads(detail or "{}").get("modes")
    return None


def _card_for(conn, segment: dict) -> int | None:
    scored = []
    for item_id, payload in conn.execute("SELECT id, payload FROM review_queue WHERE domain = ? AND kind = ?",
                                         (DOMAIN, KIND)):
        found = json.loads(payload)
        shared = journeys.same_journey(segment["start_ts"], segment["end_ts"], found["start_ts"], found["end_ts"])
        if shared:
            scored.append((shared, item_id))
    return max(scored)[1] if scored else None


def label(conn, start_ts: str, end_ts: str, mode: str, modes: list[str] | None = None) -> dict:
    """Say how a journey was travelled, from the travel log. Answers its card (raising one if it has none), changing
    the answer if it had one. Returns {"action_id", "item"}; Undo works as for any card. Commits.

    Raises service.NotFound if there is no such journey and ValueError for an answer that cannot be given."""
    segment = _segment(conn, {"start_ts": start_ts, "end_ts": end_ts})
    if segment is None:
        raise service.NotFound("that journey is no longer there")
    if json.loads(segment["features_json"] or "{}").get("from_flights"):
        raise ValueError("this flight comes from your flight records")
    if mode not in LABELS:
        raise ValueError("unknown way of travelling")
    params = {}
    if mode == "mixed":
        params["modes"] = _mixed_modes({"modes": modes})
    item_id = _card_for(conn, segment)
    if item_id is None:
        title = _title(Days(conn), segment)
        payload = {"start_ts": segment["start_ts"], "end_ts": segment["end_ts"], "from_log": True}
        # The first key can be taken by a card for a journey since split differently.
        item_id = (queue.add(DOMAIN, KIND, segment["start_ts"], title, payload, conn=conn)
                   or queue.add(DOMAIN, KIND, f"{segment['start_ts']}/{segment['end_ts']}", title, payload, conn=conn))
    return service.answer(conn, item_id, f"mode_{mode}", params)


def apply(conn, item: dict, action: str, params: dict, ctx: dict) -> dict | None:
    value = action.removeprefix("mode_")
    if value == action or value not in LABELS:
        return None
    segment = _segment(conn, item["payload"])
    if segment is None:
        raise ValueError("that journey is no longer there")
    detail = {"rule_mode": json.loads(segment["features_json"] or "{}").get("rule_mode")}
    resolution = LABELS[value]
    if value == "mixed":
        detail["modes"] = _mixed_modes(params)
        resolution = f"{resolution}: {' + '.join(LABELS[m] for m in detail['modes'])}"
    # This card's earlier answer, and any other card's answer for what is now the same journey.
    old = [r[0] for r in conn.execute(
        "SELECT id, ref_key, start_ts, end_ts FROM ml_labels WHERE kind = ? AND superseded_by IS NULL", (KIND,))
        if r[1] == item["ref_key"] or journeys.same_journey(segment["start_ts"], segment["end_ts"], r[2], r[3])]
    label_id = conn.execute(
        "INSERT INTO ml_labels (kind, ref_key, start_ts, end_ts, value, detail_json, source) "
        "VALUES (?, ?, ?, ?, ?, ?, 'review')",
        (KIND, item["ref_key"], segment["start_ts"], segment["end_ts"], value,
         json.dumps(detail))).lastrowid
    conn.executemany("UPDATE ml_labels SET superseded_by = ? WHERE id = ?", [(label_id, i) for i in old])
    journeys.apply_labels(conn)
    return {"close": ("resolved", resolution),
            "ledger": {"table": "ml_labels", "label_id": label_id, "superseded": old}}


def undo(conn, item: dict, action_row: dict) -> None:
    led = (action_row.get("after") or {}).get("ledger") or {}
    if led.get("table") != "ml_labels":
        return
    # A label is never deleted: one that supersedes itself is withdrawn.
    conn.execute("UPDATE ml_labels SET superseded_by = id WHERE id = ?", (led["label_id"],))
    conn.executemany("UPDATE ml_labels SET superseded_by = NULL WHERE id = ?", [(i,) for i in led["superseded"]])
    journeys.apply_labels(conn)


register(DOMAIN, KIND, Kind(explain=explain, apply=apply, undo=undo))
