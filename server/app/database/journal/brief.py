"""
database/journal/brief.py
~~~~~~~~~~~~~~~~~~~~~~~~~
The "day brief": everything TravelNet can work out about one day before anyone is asked
about it, computed deterministically so the interviewer never has to ask what the data
already answers.

  timeline     visits with LOCAL arrive/depart times and durations, including a stay that
               carried over from the night before or into the night after
  familiarity  per known place: how many visits, typical length, usual weekdays, and whether
               today was longer or shorter than usual (a place visited weekly for hours is a
               routine, not a highlight)
  spending     every transaction with local currency first, plus WHY it stands out: bigger
               than the user's usual for that currency, first time at that merchant, or a
               rarely used category
  travel       time in a vehicle (bus, car, train) and flights, from the phone's location fixes: steps only
               count walking, so a long journey day has few of them without being a day of doing nothing
  body         steps, distance and sleep against the user's last four weeks
  context      cities either side, mood check-ins, and earlier journal entries that mention
               the places visited

`build_brief` returns {"date", "text", "sections", "flags", "places"}. `text` is for the LLM,
`sections` for the Dashboard's "What Trevor checked" panel, `flags` the headline oddities,
`places` the known places involved (so a stated fact can be proposed as a place note).
"""

import math
import re
import sqlite3
import statistics
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from typing import Optional
from zoneinfo import ZoneInfo

from scheduled_tasks.daily_summary.base import get_date_context
from database.transaction.states import moved_money

_TS = "%Y-%m-%dT%H:%M:%SZ"
_SPEND = (f"t.is_internal = 0 AND t.is_interest = 0 AND {moved_money('t')} "
          "AND t.amount < 0 AND t.amount_gbp IS NOT NULL AND t.amount_gbp < 0")
REGULAR_VISITS = 5            # visited at least this often = a routine place
HOME_BASE_MINUTES = 480       # a place where the typical stay is 8h+ is lodging/home, not an activity
BASELINE_DAYS = 28
TRAVEL_MIN_MINUTES = 30       # less time in a vehicle than this is not worth a line (a taxi across town)
TRAVEL_DAY_HOURS = 2.0        # this long in a vehicle or in the air makes it a travel day: low steps are expected
MAX_FIX_GAP_SECONDS = 900     # a gap between two fixes longer than this says nothing about the time between them
MAX_PLAUSIBLE_KMH = 250       # faster than this between two vehicle fixes is a GPS jump, not movement
UNUSUAL_Z = 1.5
WEEKDAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]


def _parse(ts: str) -> datetime:
    return datetime.strptime(ts, _TS).replace(tzinfo=timezone.utc)


def _money(amount: float, currency: str) -> str:
    sym = {"AUD": "A$", "USD": "US$", "GBP": "£", "EUR": "€", "NZD": "NZ$", "FJD": "FJ$", "CAD": "C$"}.get(currency)
    return f"{sym}{amount:,.2f}" if sym else f"{amount:,.2f} {currency}"


def _both(amount: float, currency: str, gbp: Optional[float]) -> str:
    local = _money(abs(amount), currency)
    return local if currency == "GBP" or gbp is None else f"{local} (£{abs(gbp):,.2f})"


def _pct(values: list[float], p: float) -> float:
    s = sorted(values)
    return s[min(len(s) - 1, int(p * len(s)))]


# ---- places -----------------------------------------------------------------

def place_stats(conn, known_place_id: int, tz: ZoneInfo) -> dict:
    rows = conn.execute(
        "SELECT arrived_at, duration_mins FROM place_visits WHERE known_place_id = ? AND superseded_by IS NULL "
        "AND duration_mins IS NOT NULL", (known_place_id,)).fetchall()
    n = len(rows)
    if not n:
        return {"visits": 0}
    mins = [r["duration_mins"] for r in rows]
    days = Counter(_parse(r["arrived_at"]).astimezone(tz).weekday() for r in rows)
    return {"visits": n, "median_minutes": int(statistics.median(mins)),
            "usual_days": [WEEKDAYS[d] for d, _ in days.most_common(2)] if n >= 3 else []}


def _duration_text(m: Optional[int]) -> str:
    if m is None:
        return "ongoing"
    return f"{m // 60}h {m % 60:02d}m" if m >= 60 else f"{m} min"


def timeline(conn, lo: str, hi: str, tz: ZoneInfo, before: str, mentions: dict) -> tuple[list[dict], list[dict]]:
    rows = conn.execute("""
        SELECT v.arrived_at, v.departed_at, v.duration_mins, k.id AS kid, k.label, k.notes,
               p.locality, p.city
        FROM place_visits v JOIN known_places k ON k.id = v.known_place_id LEFT JOIN places p ON p.id = k.place_id
        WHERE v.superseded_by IS NULL AND v.arrived_at < ? AND COALESCE(v.departed_at, ?) > ?
        ORDER BY v.arrived_at""", (hi, hi, lo)).fetchall()
    visits, places = [], {}
    for r in rows:
        name = r["label"] or r["locality"] or r["city"] or "Unlabelled place"
        arr, dep = _parse(r["arrived_at"]), (_parse(r["departed_at"]) if r["departed_at"] else None)
        stats = place_stats(conn, r["kid"], tz)
        lo_dt, hi_dt = _parse(lo), _parse(hi)
        item = {
            "kid": r["kid"], "name": name, "notes": r["notes"], "stats": stats,
            "arrived": None if arr < lo_dt else arr.astimezone(tz).strftime("%H:%M"),
            "departed": None if (dep is None or dep >= hi_dt) else dep.astimezone(tz).strftime("%H:%M"),
            "minutes": r["duration_mins"], "carried_in": arr < lo_dt, "carried_out": dep is None or dep >= hi_dt,
        }
        item["regular"] = stats.get("visits", 0) >= REGULAR_VISITS
        item["home_base"] = item["regular"] and stats.get("median_minutes", 0) >= HOME_BASE_MINUTES
        if item["regular"] and not item["home_base"] and r["duration_mins"] and stats.get("median_minutes"):
            ratio = r["duration_mins"] / stats["median_minutes"]
            item["vs_usual"] = "much longer than usual" if ratio > 1.6 else "much shorter than usual" if ratio < 0.5 else "about usual"
        item["mentions"] = mentions.get(r["kid"], [])
        visits.append(item)
        if r["label"]:
            places[r["kid"]] = {"id": r["kid"], "label": r["label"], "notes": r["notes"]}
    return visits, list(places.values())


def past_mentions(conn, labels: dict[int, str], before: str) -> dict[int, list[dict]]:
    """Earlier entries that mention a place by its distinctive first word."""
    out: dict[int, list[dict]] = {}
    for kid, label in labels.items():
        word = next((w for w in re.split(r"\W+", label) if len(w) >= 5), None)
        if not word:
            continue
        rows = conn.execute(
            "SELECT COALESCE(covers_start, local_date) AS d, text FROM journal_entries "
            "WHERE provenance IN ('contemporaneous','retro') AND trevor_visible = 1 AND COALESCE(covers_start, local_date) < ? "
            "AND text LIKE ? ESCAPE '\\' ORDER BY d DESC LIMIT 2",
            (before, "%" + word.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%")).fetchall()
        out[kid] = [{"date": r["d"], "snippet": " ".join(r["text"].split())[:170]} for r in rows]
    return out


# ---- spending ---------------------------------------------------------------

def _norm_merchant(desc: Optional[str], merchant: Optional[str]) -> str:
    base = (merchant or desc or "").upper()
    return " ".join(re.sub(r"[^A-Z ]", " ", base).split()[:2])


_GENERIC = {"DEBIT", "CREDIT", "CARD_PAYMENT", "CARD PAYMENT", "PURCHASE", "COMPLETED", "PAYMENT"}


def _useful(v: Optional[str]) -> Optional[str]:
    """Drop bank boilerplate (DEBIT, CARD_PAYMENT...) that every transaction carries."""
    return None if (v or "").strip().upper() in _GENERIC else v


def spending(conn, day: str, lo: str, hi: str) -> list[dict]:
    todays = conn.execute(f"""
        SELECT t.timestamp, t.merchant, t.description, t.amount, t.currency, t.amount_gbp, t.category,
               t.sub_category, t.payee, t.payment_reference, t.transaction_type, t.transaction_detail,
               (SELECT COALESCE(p.locality, p.city, p.suburb, p.display_name) FROM places p WHERE p.id = t.place_id) AS place
        FROM transactions t WHERE t.timestamp >= ? AND t.timestamp < ? AND {_SPEND}
        ORDER BY t.timestamp LIMIT 40""", (lo, hi)).fetchall()
    if not todays:
        return []
    hist = conn.execute(f"""
        SELECT t.merchant, t.description, ABS(t.amount) AS a, t.currency, t.category FROM transactions t
        WHERE (t.timestamp < ? OR t.timestamp >= ?) AND {_SPEND}""", (lo, hi)).fetchall()
    by_cur: dict[str, list[float]] = {}
    seen, cats = set(), Counter()
    for h in hist:
        by_cur.setdefault(h["currency"], []).append(h["a"])
        seen.add(_norm_merchant(h["description"], h["merchant"]))
        if h["category"]:
            cats[h["category"]] += 1
    total = sum(cats.values())

    out = []
    for t in todays:
        cur, amt = t["currency"], abs(t["amount"])
        sample = by_cur.get(cur, [])
        reasons = []
        if len(sample) >= 20:
            med, p90 = statistics.median(sample), _pct(sample, 0.9)
            if amt >= max(p90, 2 * med):
                reasons.append(f"large for you: your usual {cur} purchase is about {_money(med, cur)} "
                               f"and only 10% are above {_money(p90, cur)}")
        key = _norm_merchant(t["description"], t["merchant"])
        if key and key not in seen and len(hist) >= 30:
            reasons.append("first time at this merchant")
        if t["category"] and total >= 50 and cats[t["category"]] / total < 0.03:
            reasons.append(f"rarely used category ({t['category']})")
        what = t["merchant"] or t["description"] or "unknown"
        seen_txt, extra = {what.lower()}, []
        for label, val in (("description", t["description"]), ("payee", t["payee"]), ("reference", t["payment_reference"]),
                           ("type", _useful(t["transaction_type"])), ("detail", _useful(t["transaction_detail"])),
                           ("sub-category", t["sub_category"]), ("at place", t["place"])):
            v = (val or "").strip()
            if v and v.lower() not in seen_txt:
                seen_txt.add(v.lower())
                extra.append(f"{label}: {v[:80]}")
        out.append({"time": t["timestamp"], "detail": "; ".join(extra), "time_known": not t["timestamp"].endswith(":00:00Z"),
                    "what": what, "category": t["category"],
                    "amount": _both(t["amount"], cur, t["amount_gbp"]), "reasons": reasons})
    return out


# ---- body, context ------------------------------------------------------------

def _km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p = math.pi / 180
    h = math.sin((lat2 - lat1) * p / 2) ** 2 + math.cos(lat1 * p) * math.cos(lat2 * p) * math.sin((lon2 - lon1) * p / 2) ** 2
    return 12742 * math.asin(math.sqrt(h))


def _hours_text(hours: float) -> str:
    m = int(round(hours * 60))
    return f"{m} min" if m < 60 else f"{m // 60} h {m % 60:02d} min"


def travel(conn, lo: str, hi: str) -> dict:
    """Time spent travelling in the day window: {"vehicle_hours", "vehicle_km", "flight_hours", "flights", "lines"}.

    Vehicle time is the gaps between consecutive phone fixes that Overland marked as driving (that includes a bus or
    train as a passenger), skipping gaps over 15 minutes and jumps faster than 250 km/h. Flights come from the flights
    table. Both tables may be missing or empty (then nothing is said): a quiet day has no travel line."""
    out = {"vehicle_hours": 0.0, "vehicle_km": 0.0, "flight_hours": 0.0, "flights": [], "lines": []}
    try:
        rows = conn.execute("SELECT timestamp, latitude, longitude, motion FROM location_overland "
                            "WHERE timestamp >= ? AND timestamp < ? ORDER BY timestamp", (lo, hi)).fetchall()
    except sqlite3.Error:
        rows = []
    seconds = km = 0.0
    for a, b in zip(rows, rows[1:]):
        if not a[3] or "driving" not in a[3]:
            continue
        dt = (_parse(b[0]) - _parse(a[0])).total_seconds()
        if dt <= 0 or dt > MAX_FIX_GAP_SECONDS:
            continue
        d = _km(a[1], a[2], b[1], b[2])
        if d / dt * 3600 > MAX_PLAUSIBLE_KMH:
            continue
        seconds += dt
        km += d
    try:
        flights = conn.execute("SELECT origin_city, destination_city, origin_iata, destination_iata, duration_mins "
                               "FROM flights WHERE departed_at < ? AND arrived_at >= ? ORDER BY departed_at", (hi, lo)).fetchall()
    except sqlite3.Error:
        flights = []
    if seconds >= TRAVEL_MIN_MINUTES * 60:
        out["vehicle_hours"], out["vehicle_km"] = seconds / 3600, km
        out["lines"].append(f"In a vehicle (bus, car or train) about {_hours_text(seconds / 3600)}, roughly {km:,.0f} km "
                            "(from the phone's location fixes)")
    for f in flights:
        route = f"{f[0] or f[2]} to {f[1] or f[3]}"
        mins = f[4] or 0
        out["flights"].append(route)
        out["flight_hours"] += mins / 60
        out["lines"].append(f"Flight: {route}" + (f", {_hours_text(mins / 60)}" if mins else ""))
    return out


def is_travel_day(t: dict) -> bool:
    return t["vehicle_hours"] + t["flight_hours"] >= TRAVEL_DAY_HOURS


def body(conn, day: str, travelling: bool = False) -> list[str]:
    cols = ("steps", "distance_km", "sleep_hours")
    row = conn.execute(f"SELECT {', '.join(cols)} FROM daily_summary WHERE date = ?", (day,)).fetchone()
    if not row:
        return []
    start = (date.fromisoformat(day) - timedelta(days=BASELINE_DAYS)).isoformat()
    lines = []
    for col, label, unit, nd in (("steps", "Steps", "", 0), ("distance_km", "Distance", " km", 1), ("sleep_hours", "Sleep", " h", 1)):
        v = row[col]
        if v is None:
            continue
        base = [r[0] for r in conn.execute(
            f"SELECT {col} FROM daily_summary WHERE date >= ? AND date < ? AND {col} IS NOT NULL", (start, day))]
        text = f"{label}: {v:,.{nd}f}{unit}"
        if col != "sleep_hours":
            text += " (walking only, not a measure of how much he travelled)"
        if len(base) >= 10 and statistics.pstdev(base) > 0:
            mean, sd = statistics.mean(base), statistics.pstdev(base)
            z = (v - mean) / sd
            text += f" (your 4-week average {mean:,.{nd}f}{unit})"
            if abs(z) >= UNUSUAL_Z:
                if z < 0 and travelling and col != "sleep_hours":
                    text += " - low, as expected: much of the day was spent travelling"
                else:
                    text += " - " + ("unusually high" if z > 0 else "unusually low")
        lines.append(text)
    return lines


def photo_line(conn, lo: str, hi: str, tz: ZoneInfo) -> list[str]:
    """How many photos were taken and when (screenshots, hidden and deleted photos excluded)."""
    try:
        r = conn.execute("""
            SELECT COUNT(*) AS n, MIN(pm.taken_at) AS first, MAX(pm.taken_at) AS last
            FROM photo_metadata pm LEFT JOIN photo_files pf ON pf.photo_id = pm.id
            WHERE pm.taken_at >= ? AND pm.taken_at < ? AND pm.is_screenshot = 0 AND pm.is_screen_recording = 0
              AND COALESCE(pf.hidden, 0) = 0 AND pf.deleted_at IS NULL""", (lo, hi)).fetchone()
    except sqlite3.OperationalError:
        return []
    if not r or not r["n"]:
        return []
    f, l = (_parse(r[k]).astimezone(tz).strftime("%H:%M") for k in ("first", "last"))
    return [f"Photos taken: {r['n']}" + (f", between {f} and {l} local time" if r["n"] > 1 else f", at {f} local time")]


def brief_photos(conn, lo: str, hi: str, limit: int = 40) -> list[dict]:
    """The day's photos that have a stored image and are not hidden, for the Dashboard to show during the interview."""
    sql = """
            SELECT pm.id, pm.taken_at{extra} FROM photo_metadata pm JOIN photo_files pf ON pf.photo_id = pm.id{join}
            WHERE pm.taken_at >= ? AND pm.taken_at < ? AND pm.is_screenshot = 0 AND pm.is_screen_recording = 0
              AND pf.path IS NOT NULL AND pf.hidden = 0 AND pf.deleted_at IS NULL
            ORDER BY pm.taken_at LIMIT ?"""
    try:       # with the current description (status ok only), when the table exists
        rows = conn.execute(sql.format(
            extra=", CASE WHEN pd.status = 'ok' THEN pd.summary END AS description",
            join=" LEFT JOIN photo_descriptions pd ON pd.photo_id = pm.id AND pd.is_current = 1"), (lo, hi, limit)).fetchall()
        return [{"id": r["id"], "taken_at": r["taken_at"], "description": r["description"]} for r in rows]
    except sqlite3.OperationalError:
        pass
    try:
        return [{"id": r["id"], "taken_at": r["taken_at"]} for r in conn.execute(sql.format(extra="", join=""), (lo, hi, limit))]
    except sqlite3.OperationalError:
        return []


def context(conn, day: str) -> list[str]:
    d = date.fromisoformat(day)
    lines = []
    prev = conn.execute("SELECT city, country FROM daily_summary WHERE date = ?", ((d - timedelta(days=1)).isoformat(),)).fetchone()
    nxt = conn.execute("SELECT city, country FROM daily_summary WHERE date = ?", ((d + timedelta(days=1)).isoformat(),)).fetchone()
    if prev and prev["city"]:
        lines.append(f"Day before: {prev['city']}, {prev['country']}")
    if nxt and nxt["city"]:
        lines.append(f"Day after: {nxt['city']}, {nxt['country']}")
    mood = conn.execute("SELECT avg_valence, mood_entries FROM daily_summary WHERE date = ?", (day,)).fetchone()
    if mood and mood["mood_entries"]:
        lines.append(f"Mood check-ins that day: {mood['mood_entries']}, average valence {mood['avg_valence']:.2f} (-1 to 1)")
    return lines


# ---- assemble ---------------------------------------------------------------

def build_brief(conn, day: str) -> dict:
    ctx = get_date_context(conn, day)
    lo, hi = ctx["utc_start"], ctx["utc_end"]
    tz = ZoneInfo(ctx["timezone"])
    srow = conn.execute("SELECT city, country, spend_complete FROM daily_summary WHERE date = ?", (day,)).fetchone()

    labels = {r["id"]: r["label"] for r in conn.execute("""
        SELECT DISTINCT k.id, k.label FROM place_visits v JOIN known_places k ON k.id = v.known_place_id
        WHERE v.superseded_by IS NULL AND v.arrived_at < ? AND COALESCE(v.departed_at, ?) > ? AND k.label IS NOT NULL""",
        (hi, hi, lo))}
    visits, places = timeline(conn, lo, hi, tz, day, past_mentions(conn, labels, day))
    spend = spending(conn, day, lo, hi)
    sections, flags = [], []

    where = ", ".join(x for x in ((srow["city"], srow["country"]) if srow else ()) if x)
    head = [f"Date: {day} ({WEEKDAYS[date.fromisoformat(day).weekday()]})" + (f", {where}" if where else ""),
            f"Local timezone: {ctx['timezone']}"]
    sections.append({"title": "Day", "lines": head})

    tl = []
    for v in visits:
        when = (f"{v['arrived'] or 'from the night before'} - {v['departed'] or 'into the night'}"
                if v["arrived"] or v["departed"] else "all day")
        line = f"{when}  {v['name']}  ({_duration_text(v['minutes'])})"
        s = v["stats"]
        if s.get("visits"):
            line += f" | {s['visits']} visits so far"
            if v["home_base"]:
                line += " - HOME BASE (where you usually stay overnight)"
            elif v["regular"]:
                line += f", usually ~{_duration_text(s['median_minutes'])}"
                if s.get("usual_days"):
                    line += f", mostly {'/'.join(s['usual_days'])}"
                line += " - a ROUTINE place" + (f"; today {v['vs_usual']}" if v.get("vs_usual") else "")
        if v["notes"]:
            line += f" | note: {v['notes']}"
        tl.append(line)
        for m in v["mentions"]:
            tl.append(f"    earlier entry ({m['date']}) mentions it: \"{m['snippet']}\"")
        if v.get("vs_usual") in ("much longer than usual", "much shorter than usual"):
            flags.append(f"{v['name']}: {v['vs_usual']}")
    sections.append({"title": "Timeline (local time)", "lines": tl or ["No known-place visits recorded."]})

    sp = []
    for t in spend:
        when = "" if not t["time_known"] else ""
        sp.append(f"{t['what']}  {t['amount']}" + (f"  [{t['category']}]" if t["category"] else "")
                  + ("  <-- " + "; ".join(t["reasons"]) if t["reasons"] else "")
                  + (f"\n    ({t['detail']})" if t["detail"] else ""))
        if t["reasons"]:
            flags.append(f"{t['what']} {t['amount']}: {t['reasons'][0]}")
    if not sp:
        sp = ["No spending recorded" + ("" if srow and srow["spend_complete"] else " (transactions for this period may not be uploaded yet)")]
    elif srow and not srow["spend_complete"]:
        sp.append("(spending for this day may be incomplete)")
    sections.append({"title": "Spending (local currency first)", "lines": sp})

    tv = travel(conn, lo, hi)
    if tv["lines"]:
        sections.append({"title": "Travel", "lines": tv["lines"]})
        if is_travel_day(tv):
            flags.append("Travel day: " + "; ".join(tv["lines"]) + ". Ask about the journey, not about being inactive")
    b = body(conn, day, travelling=is_travel_day(tv))
    for line in b:
        if "unusually" in line:
            flags.append(line)
    if b:
        sections.append({"title": "Body", "lines": b})
    c = photo_line(conn, lo, hi, tz) + context(conn, day)
    if c:
        sections.append({"title": "Context", "lines": c})

    text = "\n\n".join(f"{s['title']}:\n" + "\n".join(s["lines"]) for s in sections)
    if places:
        text += "\n\nKnown place ids (for notes): " + "; ".join(f"{p['id']} = {p['label']}" for p in places)
    if flags:
        text += "\n\nStand-out things (ask about these first):\n" + "\n".join(f"- {f}" for f in flags)
    return {"date": day, "text": text, "sections": sections, "flags": flags, "places": places,
            "photos": brief_photos(conn, lo, hi), "timezone": ctx["timezone"]}
