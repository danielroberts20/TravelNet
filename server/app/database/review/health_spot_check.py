"""
database/review/health_spot_check.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The health ``health_spot_check`` kind: an occasional card asking whether Apple Health shows the same figure for one
metric on one day as TravelNet holds.

Checking takes real effort, so a card is raised at most once every 10 to 20 days and only when none is waiting. The day
is a random one from the last ``LOOK_BACK_DAYS``, old enough for late data to have arrived, and in the time zone the
owner is in now (Apple Health cuts old days in the phone current zone, so other days would differ for no fault). The
answer is stored in ``ml_labels``. No answer changes a health record.
"""

import hashlib
import json
import random
import re
from datetime import date, datetime, timedelta, timezone

from database.review import low_sleep
from database.review.queue import table as queue
from database.review.registry import Kind, register

KIND = "health_spot_check"
DOMAIN = "health"
VERSION = 1

MIN_AGE_DAYS = 3
LOOK_BACK_DAYS = 60
GAP_DAYS = (10, 20)         # between one card and the next

# key: label, health_quantity metric, stored unit -> shown unit divisor, shown unit, decimals, allowed difference
# (absolute, relative), and another unit Apple Health may be set to (name, multiplier from the shown unit)
METRICS = {
    "steps": ("Steps", "Step Count", 1, "steps", 0, (1, 0.01), None),
    "distance": ("Walking + running distance", "Walking + Running Distance", 1, "km", 2, (0.05, 0.01), ("mi", 0.621371)),
    "active_energy": ("Active energy", "Active Energy", 4.184, "kcal", 0, (2, 0.01), ("kJ", 4.184)),
    "exercise": ("Exercise minutes", "Apple Exercise Time", 1, "min", 0, (1, 0), None),
    "flights": ("Flights climbed", "Flights Climbed", 1, "floors", 0, (0.5, 0), None),
    "daylight": ("Time in daylight", "Time in Daylight", 1, "min", 0, (2, 0.01), None),
    "sleep": ("Time asleep", None, 1, "h m", 0, (5, 0), None),      # held in minutes
}

HINT = {"sleep": "Health > Browse > Sleep > the night ending on this date > Time Asleep"}


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _days(conn):
    from ml.features.common import Days
    return Days(conn)


def value_of(conn, key: str, day: str, days=None) -> float | None:
    """What TravelNet holds for one metric on one local day, in the shown unit, or None when it holds nothing."""
    days = days or _days(conn)
    if key == "sleep":
        since = _iso(datetime.fromisoformat(day).replace(tzinfo=timezone.utc) - timedelta(days=3))
        night = low_sleep.nights(conn, since).get(day)
        return round(night["hours"] * 60) if night else None
    _, metric, divisor, *_ = METRICS[key]
    start, end = days.bounds(day)
    total = conn.execute(
        "SELECT SUM(value) FROM health_quantity WHERE metric = ? AND timestamp >= ? AND timestamp < ?",
        (metric, _iso(datetime.fromtimestamp(start, timezone.utc)), _iso(datetime.fromtimestamp(end, timezone.utc))),
    ).fetchone()[0]
    return None if total is None else total / divisor


def show(key: str, value: float) -> str:
    """The value as the card writes it."""
    if key == "sleep":
        hours, minutes = divmod(round(value), 60)
        return f"{hours}h {minutes}m"
    _, _, _, unit, places, _, other = METRICS[key]
    text = f"{value:,.{places}f} {unit}"
    if other:
        text += f" ({value * other[1]:,.{places}f} {other[0]})"
    return text


def parse(key: str, typed) -> float:
    """The number typed from Apple Health. Sleep takes hours and minutes: 7h 32m, 7:32 or 7 32."""
    text = str(typed or "").strip().lower().replace(",", "")
    if key == "sleep":
        m = re.fullmatch(r"(\d{1,2})\s*(?:h|:|\s)\s*(?:([0-5]?\d)\s*(?:m|min)?)?", text)
        if not m:
            raise ValueError("type the time asleep like 7h 32m")
        return int(m[1]) * 60 + int(m[2] or 0)
    m = re.match(r"\d+(\.\d+)?", text)
    if not m:
        raise ValueError("type the number Apple Health shows")
    return float(m[0])


def agrees(key: str, ours: float, apple: float) -> bool:
    """Whether the typed number is the same figure, allowing for rounding and the other unit."""
    _, _, _, _, _, (absolute, relative), other = METRICS[key]
    for factor in [1] + ([other[1]] if other else []):
        if abs(apple - ours * factor) <= max(absolute * factor, relative * ours * factor) + 1e-9:
            return True
    return False


def _due(conn, now: datetime) -> bool:
    last = conn.execute("SELECT ref_key, created_at, status FROM review_queue WHERE domain = ? AND kind = ? "
                        "ORDER BY id DESC LIMIT 1", (DOMAIN, KIND)).fetchone()
    if conn.execute("SELECT 1 FROM review_queue WHERE domain = ? AND kind = ? AND status = ?",
                    (DOMAIN, KIND, "open")).fetchone():
        return False
    if last is None:
        return True
    gap = random.Random(last["ref_key"]).randint(*GAP_DAYS)         # random, but the same on every scan
    return now >= low_sleep._parse(last["created_at"]) + timedelta(days=gap)


def scan(conn, now: datetime | None = None, rng: random.Random | None = None) -> dict:
    """Raise one card when one is due."""
    if not (low_sleep._exists(conn, "health_quantity") and low_sleep._exists(conn, "health_sleep")):
        return {"raised": 0}
    now = now or datetime.now(timezone.utc)
    if not _due(conn, now):
        return {"raised": 0}
    rng = rng or random.Random()
    days = _days(conn)
    today = date.fromisoformat(days.date_of(now.timestamp()))
    zone = days.ctx(today.isoformat())["timezone"]
    candidates = [(d, k) for d in ((today - timedelta(days=n)).isoformat()
                                   for n in range(MIN_AGE_DAYS, LOOK_BACK_DAYS + 1))
                  if days.ctx(d)["timezone"] == zone for k in METRICS]
    rng.shuffle(candidates)
    # Metric first, so one that is rarely recorded comes up as often as the rest.
    for key in rng.sample(list(METRICS), len(METRICS)):
        for day, k in candidates:
            if k != key or not value_of(conn, key, day, days):
                continue
            item = queue.add(DOMAIN, KIND, f"{day}|{key}",
                             f"Check against Apple Health: {METRICS[key][0].lower()} on {low_sleep._day(day)}",
                             {"day": day, "metric": key, "timezone": zone}, conn=conn)
            if item is None:
                continue
            low_sleep._explain(conn, item)
            return {"raised": 1}
    return {"raised": 0}


def explain(conn, item: dict) -> dict:
    if item["status"] != "open" and item.get("explanation"):
        return item["explanation"]        # an answered card keeps what was asked
    day, key = item["payload"]["day"], item["payload"]["metric"]
    label = METRICS[key][0]
    ours = value_of(conn, key, day)
    shown = show(key, ours) if ours is not None else "nothing"
    reason = "An occasional check that what TravelNet holds is what your phone holds. Nothing is changed by your answer."
    actions = [
        {"id": "matches", "chip": True, "label": "It matches", "needs": [], "defaults": {},
         "consequence": "Records that Apple Health agrees."},
        {"id": "different", "chip": True, "label": "It differs", "needs": ["value"],
         "defaults": {"placeholder": "e.g. 7h 32m" if key == "sleep" else f"Apple Health value ({METRICS[key][3]})"},
         "consequence": "Records the figure Apple Health shows."},
        {"id": "cant_check", "chip": True, "label": "Skip", "needs": [], "defaults": {}, "consequence": "Closes this card."},
        {"id": "snooze", "label": "Snooze", "needs": ["until"], "defaults": {"until": "7d"}, "untils": ["1d", "7d"],
         "consequence": "Hides it for a day or a week. It returns by itself."},
        {"id": "ask_later", "label": "Ask me later", "needs": [], "defaults": {},
         "consequence": "Moves it to the bottom of the list without deciding."}]
    rows = [["TravelNet", shown],
            ["Where to look", HINT.get(key, f"Health > Search > {label} > D tab > this date")]]
    ex = {"version": VERSION, "type": KIND,
          "headline": f"Does Apple Health show {shown} for {label.lower()} on {low_sleep._day(day)}?",
          "reason": reason, "cause": None,
          "evidence": {"table": {"columns": ["", ""], "rows": rows}, "diff": None, "more": {"api": {}, "manual": {}},
                       "truncated": 0},
          "context": {}, "account": None, "scope": {"source": "health", "currency": None},
          "actions": [{**a, "reversible": True} for a in actions],
          "suggestion": {"action": None, "confidence": "low", "code": "spot_check", "reason": "", "params": {}},
          "severity": None, "group_key": KIND}
    ex["hash"] = hashlib.sha1(json.dumps({k: ex[k] for k in ("headline", "evidence", "actions")},
                                         sort_keys=True).encode()).hexdigest()[:16]
    return ex


def apply(conn, item: dict, action: str, params: dict, ctx: dict) -> dict | None:
    if action not in ("matches", "different", "cant_check"):
        return None
    day, key = item["payload"]["day"], item["payload"]["metric"]
    if action == "cant_check":
        return {"close": ("dismissed", "Skipped")}
    ours = value_of(conn, key, day)
    apple = parse(key, params.get("value")) if action == "different" else ours
    same = action == "matches" or (ours is not None and agrees(key, ours, apple))
    detail = {"day": day, "metric": key, "travelnet": ours, "apple": apple, "unit": METRICS[key][3],
              "typed": params.get("value") if action == "different" else None}
    label_id = conn.execute(
        "INSERT INTO ml_labels (kind, ref_key, start_ts, value, detail_json, source) VALUES (?, ?, ?, ?, ?, ?)",
        (KIND, item["ref_key"], day, "match" if same else "mismatch", json.dumps(detail), "review")).lastrowid
    typed = str(params.get("value") or "").strip()[:20]
    ours_text = show(key, ours) if ours is not None else "nothing"
    resolution = "Apple Health agrees" if same else f"Differs: Apple Health {typed}, TravelNet {ours_text}"
    return {"close": ("resolved", resolution), "ledger": {"table": "ml_labels", "label_id": label_id}}


def undo(conn, item: dict, action_row: dict) -> None:
    led = (action_row.get("after") or {}).get("ledger") or {}
    if led.get("table") == "ml_labels":
        # A label is never deleted: one that supersedes itself is withdrawn.
        conn.execute("UPDATE ml_labels SET superseded_by = id WHERE id = ?", (led["label_id"],))


register(DOMAIN, KIND, Kind(explain=explain, apply=apply, undo=undo))
