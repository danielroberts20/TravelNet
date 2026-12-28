"""
database/journal/manage.py
~~~~~~~~~~~~~~~~~~~~~~~~~~
Queries behind the Dashboard's Journal page: day cards for days still missing an
entry, a day's detail (map track, places, spend, photos), and entry management.

Pure functions over an open sqlite3 connection (row_factory=sqlite3.Row).
"""

import json
import sqlite3
from datetime import date, datetime, timedelta, timezone
from typing import Optional

from database.journal import locks
from database.journal.coverage import counted_days
from database.journal.rules import rule_for
from database.periods.accessor import list_periods
from database.transaction.states import moved_money
from scheduled_tasks.daily_summary.base import get_date_context

CARD_COLUMNS = (
    "date", "timezone", "country", "city", "steps", "distance_km", "spend_gbp", "transaction_count",
    "photo_count", "temp_max_c", "temp_min_c", "weathercode", "sleep_hours", "was_in_transit",
    "distinct_places", "new_places_visited", "avg_valence", "mood_entries", "travel_phase", "day_label",
)
TRACK_MAX_POINTS = 400
LIST_LIMIT_MAX = 500
EDITABLE_FIELDS = ("text", "rating", "energy", "tags")
DATE_FIELDS = ("covers_start", "covers_end")
MAX_COVERS_DAYS = 14          # same limit as a new entry (upload/journal/router.py)


def _entry_brief(r) -> dict:
    return {"id": r["id"], "provenance": r["provenance"], "source": r["source"], "lag_days": r["lag_days"],
            "covers_start": r["covers_start"], "covers_end": r["covers_end"],
            "snippet": (r["text"] or "")[:160]}


_SPEND_FILTER = f"""
    t.is_internal = 0 AND t.is_interest = 0 AND {moved_money('t')}
    AND t.amount < 0 AND t.amount_gbp IS NOT NULL AND t.amount_gbp < 0
"""


def _spend_rows(rows) -> dict[str, list[dict]]:
    """Group (date, currency, local, gbp, n) rows into {date: [{currency, local, gbp, count}]}.

    Most-used currency first. Local amounts are in each transaction's own currency, so a day
    with two currencies yields two entries; gbp is the GBP equivalent of that currency's spend.
    """
    out: dict[str, list[dict]] = {}
    for r in rows:
        out.setdefault(r["date"], []).append({
            "currency": r["currency"], "local": round(r["local"], 2),
            "gbp": round(r["gbp"], 2), "count": r["n"]})
    for entries in out.values():
        entries.sort(key=lambda e: (-e["count"], e["currency"]))
    return out


def spend_by_day(conn, start: date, end: date) -> dict[str, list[dict]]:
    """Per-currency spend for each local day in [start, end], using each day's stored UTC window."""
    return _spend_rows(conn.execute(f"""
        SELECT ds.date AS date, t.currency AS currency, SUM(ABS(t.amount)) AS local,
               SUM(ABS(t.amount_gbp)) AS gbp, COUNT(*) AS n
        FROM daily_summary ds
        JOIN transactions t ON t.timestamp >= ds.utc_start AND t.timestamp < ds.utc_end
        WHERE ds.date >= ? AND ds.date <= ? AND {_SPEND_FILTER}
        GROUP BY ds.date, t.currency""", (start.isoformat(), end.isoformat())).fetchall())


CARD_PHOTOS = 4


def photos_by_day(conn, start: date, end: date) -> dict[str, list[int]]:
    """{date: [photo ids with a visible stored image, oldest first]} for each local day (daily_summary windows)."""
    try:
        rows = conn.execute("""
            SELECT ds.date AS date, pm.id AS id
            FROM daily_summary ds
            JOIN photo_metadata pm ON pm.taken_at >= ds.utc_start AND pm.taken_at < ds.utc_end
            JOIN photo_files pf ON pf.photo_id = pm.id
            WHERE ds.date >= ? AND ds.date <= ? AND pm.is_screenshot = 0 AND pm.is_screen_recording = 0
              AND pf.path IS NOT NULL AND pf.hidden = 0 AND pf.deleted_at IS NULL
            ORDER BY pm.taken_at""", (start.isoformat(), end.isoformat())).fetchall()
    except sqlite3.OperationalError:            # photo tables not present (fresh DB / tests)
        return {}
    out: dict[str, list[int]] = {}
    for r in rows:
        out.setdefault(r["date"], []).append(r["id"])
    return out


def list_days(conn, mode: str, today: date, trip_start: date, retro_count_days: int) -> list[dict]:
    """Cards for each day from the trip start to yesterday, newest first.

    mode "gaps": only days with no entry that counts for reminders (same rule as
    database.journal.coverage). mode "all": every day, with the entries covering it.
    Entries too weak to count (an old single-day retro entry) still appear on the card.
    """
    end = today - timedelta(days=1)
    if end < trip_start:
        return []
    periods = list_periods(conn)
    counted = counted_days(conn, trip_start, end, retro_count_days, periods)

    cols = ", ".join(CARD_COLUMNS)
    summaries = {r["date"]: r for r in conn.execute(
        f"SELECT {cols} FROM daily_summary WHERE date >= ? AND date <= ?",
        (trip_start.isoformat(), end.isoformat()))}

    by_day: dict[str, list[dict]] = {}
    for r in conn.execute("""
        SELECT id, provenance, source, lag_days, covers_start, covers_end, local_date, text FROM journal_entries
        WHERE provenance IN ('contemporaneous', 'retro')
          AND COALESCE(covers_end, local_date) >= ? AND COALESCE(covers_start, local_date) <= ?
        ORDER BY ts_utc""", (trip_start.isoformat(), end.isoformat())):
        s = date.fromisoformat(r["covers_start"] or r["local_date"])
        e = date.fromisoformat(r["covers_end"] or r["local_date"])
        d = max(s, trip_start)
        while d <= min(e, end):
            by_day.setdefault(d.isoformat(), []).append(_entry_brief(r))
            d += timedelta(days=1)

    spend = spend_by_day(conn, trip_start, end)
    photos = photos_by_day(conn, trip_start, end)
    locked = locks.locked_days(conn)

    out = []
    d = end
    while d >= trip_start:
        iso = d.isoformat()
        rule = rule_for(periods, d, retro_count_days)
        # 'off' periods expect nothing; a weekly period's week is not missed until it is over
        expected = rule.cadence == "daily" or (rule.cadence == "weekly" and d - timedelta(days=d.weekday()) + timedelta(days=6) < today)
        if mode == "all" or (d not in counted and expected):
            card = {k: summaries[iso][k] for k in CARD_COLUMNS} if iso in summaries else {"date": iso}
            card["date"] = iso
            card["counted"] = d in counted
            card["spend"] = spend.get(iso, [])
            card["photos"] = photos.get(iso, [])[:CARD_PHOTOS]          # ids for the thumbnail strip
            card["photos_total"] = len(photos.get(iso, []))
            card["entries"] = by_day.get(iso, [])
            card["locked"] = iso in locked
            out.append(card)
        d -= timedelta(days=1)
    return out


def _downsample(rows: list, limit: int) -> list:
    if len(rows) <= limit:
        return rows
    step = len(rows) / limit
    return [rows[int(i * step)] for i in range(limit)] + [rows[-1]]


def _track(conn, lo: str, hi: str) -> list[list[float]]:
    """The day's line as [lon, lat]: the cleaned track (ml/location/gps_clean/), or the recorded point where a fix is not
    cleaned yet. Spikes are left out, and a still stretch is one point."""
    rows = conn.execute("SELECT timestamp, longitude, latitude FROM location_unified_clean WHERE timestamp >= ? "
                        "AND timestamp < ? AND latitude IS NOT NULL ORDER BY timestamp", (lo, hi)).fetchall()
    clean = {}
    if conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'location_track_clean'").fetchone():
        clean = {r[0]: r for r in conn.execute(
            "SELECT o.timestamp, c.longitude, c.latitude, c.spike FROM location_overland o "
            "JOIN location_track_clean c ON c.overland_id = o.id WHERE o.timestamp >= ? AND o.timestamp < ?", (lo, hi))}
    out = []
    for ts, lon, lat in rows:
        c = clean.get(ts)
        if c is not None and c[3]:
            continue
        point = [c[1], c[2]] if c is not None else [lon, lat]
        if not out or out[-1] != point:
            out.append(point)
    return out


_DAY_PHOTO_SQL = """
    SELECT pm.id, pm.taken_at, pm.latitude, pm.longitude, pf.path IS NOT NULL AS has_file,
           COALESCE(pf.hidden, 0) AS hidden, pf.width, pf.height{extra}
    FROM photo_metadata pm LEFT JOIN photo_files pf ON pf.photo_id = pm.id{join}
    WHERE pm.taken_at >= ? AND pm.taken_at < ? AND pm.is_screenshot = 0 AND pm.is_screen_recording = 0
      AND pf.deleted_at IS NULL
    ORDER BY pm.taken_at LIMIT 300"""


def day_photos(conn, lo: str, hi: str) -> list[dict]:
    """All of the day's photos (not just geotagged ones): the gallery needs ids and whether an image is stored; the map
    uses the ones with a location. Deleted photos are excluded; hidden ones are kept so they can be unhidden. Each
    carries the owner's comment and whether Trevor may read it (for the Dashboard only: Trevor reads photos_visible).
    If the comments table does not exist (an older database), the photos are still listed, without comments."""
    comments = (", pc.comment AS comment, COALESCE(pc.trevor_visible, 0) AS comment_trevor",
                " LEFT JOIN photo_comments pc ON pc.photo_id = pm.id")
    described = (", CASE WHEN pd.status = 'ok' THEN pd.summary END AS description, pd.status AS description_status, "
                 "CASE WHEN pd.status = 'ok' THEN pd.keywords_json END AS description_keywords, "
                 "pd.prompt_version AS description_version, (rq.photo_id IS NOT NULL) AS redescribe_queued",
                 " LEFT JOIN photo_descriptions pd ON pd.photo_id = pm.id AND pd.is_current = 1"
                 " LEFT JOIN photo_redescribe_queue rq ON rq.photo_id = pm.id")
    plain = {"comment": None, "comment_trevor": 0, "description": None, "description_status": None,
             "description_keywords": None, "description_version": None, "redescribe_queued": 0}
    for parts in ((comments, described), (described,), (comments,), ()):
        sql = _DAY_PHOTO_SQL.format(extra="".join(p[0] for p in parts), join="".join(p[1] for p in parts))
        try:
            rows = [dict(r) for r in conn.execute(sql, (lo, hi))]
        except sqlite3.OperationalError:
            continue
        out = []
        for r in rows:
            r = {**plain, **r}
            r["description_keywords"] = _keywords(r["description_keywords"])
            r["redescribe_queued"] = bool(r["redescribe_queued"])
            out.append(r)
        return out
    return []


def _keywords(raw) -> list[str]:
    try:
        v = json.loads(raw) if raw else []
    except (TypeError, ValueError):
        return []
    return [str(k) for k in v] if isinstance(v, list) else []


def day_detail(conn, day: str) -> dict:
    """Everything the enlarged card shows for one local day."""
    ctx = get_date_context(conn, day)
    lo, hi = ctx["utc_start"], ctx["utc_end"]

    cols = ", ".join(CARD_COLUMNS)
    row = conn.execute(f"SELECT {cols} FROM daily_summary WHERE date = ?", (day,)).fetchone()
    summary = {k: row[k] for k in CARD_COLUMNS} if row else {"date": day}
    if not summary.get("timezone"):
        summary["timezone"] = ctx["timezone"]

    track = _downsample(_track(conn, lo, hi), TRACK_MAX_POINTS)

    visits = [dict(r) for r in conn.execute("""
        SELECT v.arrived_at, v.departed_at, v.duration_mins, k.label, k.latitude, k.longitude,
               p.city, p.locality
        FROM place_visits v JOIN known_places k ON k.id = v.known_place_id LEFT JOIN places p ON p.id = k.place_id
        WHERE v.arrived_at >= ? AND v.arrived_at < ? AND v.superseded_by IS NULL
        ORDER BY v.arrived_at""", (lo, hi))]

    transactions = [dict(r) for r in conn.execute(f"""
        SELECT t.timestamp, t.merchant, t.description, t.amount, t.currency, t.amount_gbp, t.category
        FROM transactions t
        WHERE t.timestamp >= ? AND t.timestamp < ? AND {_SPEND_FILTER}
        ORDER BY t.timestamp LIMIT 40""", (lo, hi))]
    spend = _spend_rows(conn.execute(f"""
        SELECT ? AS date, t.currency AS currency, SUM(ABS(t.amount)) AS local, SUM(ABS(t.amount_gbp)) AS gbp,
               COUNT(*) AS n FROM transactions t
        WHERE t.timestamp >= ? AND t.timestamp < ? AND {_SPEND_FILTER} GROUP BY t.currency""",
        (day, lo, hi)).fetchall()).get(day, [])

    photos = day_photos(conn, lo, hi)

    flights = [dict(r) for r in conn.execute("""
        SELECT origin_city, destination_city, origin_iata, destination_iata, departed_at, arrived_at
        FROM flights WHERE departed_at < ? AND arrived_at >= ? ORDER BY departed_at""", (hi, lo))]

    entry_rows = conn.execute("""
        SELECT id, provenance, source, lag_days, local_date, covers_start, covers_end, text, mood_self, rating, energy, tags,
               trevor_visible
        FROM journal_entries
        WHERE provenance IN ('contemporaneous', 'retro')
          AND COALESCE(covers_start, local_date) <= ? AND COALESCE(covers_end, local_date) >= ?
        ORDER BY ts_utc""", (day, day)).fetchall()
    locked = locks.locked_days(conn)
    entries = [{**dict(r), "locked": locks.entry_locked(r, locked)} for r in entry_rows]

    return {"date": day, "utc_start": lo, "utc_end": hi, "summary": summary, "track": track,
            "visits": visits, "transactions": transactions, "spend": spend, "photos": photos, "flights": flights,
            "entries": entries, "locked": day in locked}


# ---- entries ----------------------------------------------------------------

def list_entries(conn, q: Optional[str] = None, provenance: Optional[str] = None, source: Optional[str] = None,
                 date_from: Optional[str] = None, date_to: Optional[str] = None,
                 limit: int = 50, offset: int = 0) -> dict:
    where, args = [], []
    if q:
        where.append("text LIKE ? ESCAPE '\\'")
        args.append("%" + q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%")
    if provenance:
        where.append("provenance = ?"); args.append(provenance)
    if source:
        where.append("source = ?"); args.append(source)
    if date_from:
        where.append("COALESCE(covers_end, local_date) >= ?"); args.append(date_from)
    if date_to:
        where.append("COALESCE(covers_start, local_date) <= ?"); args.append(date_to)
    clause = ("WHERE " + " AND ".join(where)) if where else ""
    limit = max(1, min(limit, LIST_LIMIT_MAX))

    total = conn.execute(f"SELECT COUNT(*) FROM journal_entries {clause}", args).fetchone()[0]
    rows = conn.execute(f"""
        SELECT id, ts_utc, local_date, covers_start, covers_end, source, provenance, lag_days, text,
               rating, energy, tags, mood_self, valence_self, place_id, created_at, trevor_visible
        FROM journal_entries {clause} ORDER BY COALESCE(covers_end, local_date) DESC, ts_utc DESC
        LIMIT ? OFFSET ?""", [*args, limit, max(0, offset)]).fetchall()
    locked = locks.locked_days(conn)
    return {"total": total, "entries": [{**dict(r), "locked": locks.entry_locked(r, locked)} for r in rows]}


def get_entry(conn, entry_id: str):
    return conn.execute("SELECT * FROM journal_entries WHERE id = ?", (entry_id,)).fetchone()


def set_trevor_visible(conn, entry_id: str, visible: bool) -> bool:
    """Switch whether Trevor may read an entry (its text, and its place in the search index). Returns False if not found.
    Not an edit of the entry, so it works on locked days too."""
    cur = conn.execute("UPDATE journal_entries SET trevor_visible = ? WHERE id = ?", (1 if visible else 0, entry_id))
    return cur.rowcount > 0


def update_entry(conn, entry_id: str, fields: dict) -> bool:
    """Update editable fields. Raises ValueError for invalid values. Returns False if not found."""
    sets, args = [], []
    for k in EDITABLE_FIELDS:
        if k not in fields:
            continue
        v = fields[k]
        if k == "text":
            if not isinstance(v, str) or not v.strip():
                raise ValueError("text cannot be empty")
            v = v.strip()
        elif k in ("rating", "energy"):
            lim = 10 if k == "rating" else 5
            if v in ("", None, 0):
                v = None
            elif not isinstance(v, int) or not 1 <= v <= lim:
                raise ValueError(f"{k} must be 1-{lim}")
        elif k == "tags":
            v = v.strip() or None if isinstance(v, str) else None
        sets.append(f"{k} = ?"); args.append(v)
    if not sets:
        raise ValueError("nothing to update")
    cur = conn.execute(f"UPDATE journal_entries SET {', '.join(sets)} WHERE id = ?", [*args, entry_id])
    return cur.rowcount > 0


def _parse_day(value, what: str) -> date:
    try:
        return date.fromisoformat(value)
    except (TypeError, ValueError):
        raise ValueError(f"{what} must be a date (YYYY-MM-DD)")


def change_dates(conn, row, fields: dict) -> dict:
    """Move the days an entry is about. `fields` may hold covers_start and covers_end (YYYY-MM-DD).

    Giving only covers_start moves the whole entry (its length is kept); giving only covers_end changes where it ends.
    The entry keeps the moment it was written (ts_utc, local_date). What follows from the new dates is recomputed
    the same way a new entry is: it is "retro" when it starts before the day it was written (lag_days = days from its
    last day to the writing day), otherwise contemporaneous. A quick entry that turns retro becomes source "retro" (and back);
    other sources (full, drafted, import) are kept. An unconfirmed telemetry draft keeps its provenance.

    Raises ValueError for an invalid change and locks.DayLocked if the old or the new days are locked. Returns what the
    caller needs for the follow-up: {"old_days", "new_days", "covers_start", "covers_end", "provenance", "lag_days", "source"}.
    """
    old_start, old_end = (date.fromisoformat(d) for d in locks.span(row))
    written = date.fromisoformat(row["local_date"])
    if "covers_start" in fields:
        start = _parse_day(fields["covers_start"], "covers_start")
        end = _parse_day(fields["covers_end"], "covers_end") if "covers_end" in fields else start + (old_end - old_start)
    else:
        start = old_start
        end = _parse_day(fields["covers_end"], "covers_end")
    if end < start:
        raise ValueError("the last day is before the first day")
    if end > written:
        raise ValueError(f"an entry cannot be about a day after the day it was written ({written.isoformat()})")
    if (end - start).days + 1 > MAX_COVERS_DAYS:
        raise ValueError(f"an entry can cover at most {MAX_COVERS_DAYS} days")
    locks.check_range(conn, start.isoformat(), end.isoformat())

    provenance, source = row["provenance"], row["source"]
    if provenance in ("contemporaneous", "retro"):
        retro = start < written
        provenance = "retro" if retro else "contemporaneous"
        if retro and source == "quick":
            source = "retro"
        elif not retro and source == "retro":
            source = "quick"
    lag = (written - end).days if provenance == "retro" else None
    conn.execute("UPDATE journal_entries SET covers_start = ?, covers_end = ?, provenance = ?, source = ?, lag_days = ? "
                 "WHERE id = ?", (start.isoformat(), end.isoformat(), provenance, source, lag, row["id"]))
    days = lambda s, e: [(s + timedelta(days=i)).isoformat() for i in range((e - s).days + 1)]
    return {"old_days": days(old_start, old_end), "new_days": days(start, end), "covers_start": start.isoformat(),
            "covers_end": end.isoformat(), "provenance": provenance, "lag_days": lag, "source": source}


def delete_entry(conn, entry_id: str) -> bool:
    return conn.execute("DELETE FROM journal_entries WHERE id = ?", (entry_id,)).rowcount > 0


def export_entries(conn, fmt: str) -> tuple[str, str, str]:
    """Return (content, media_type, filename) for all entries, oldest first."""
    rows = [dict(r) for r in conn.execute("SELECT * FROM journal_entries ORDER BY COALESCE(covers_start, local_date), ts_utc")]
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d")
    if fmt == "md":
        parts = ["# Journal\n"]
        for r in rows:
            span = r["covers_start"] if r["covers_start"] == r["covers_end"] else f"{r['covers_start']} to {r['covers_end']}"
            note = f"{r['provenance']}" + (f", written {r['lag_days']} days later" if r["lag_days"] else "")
            parts.append(f"## {span or r['local_date']}\n\n*{note}*\n\n{r['text']}\n")
        return "\n".join(parts), "text/markdown", f"journal_{stamp}.md"
    import json
    return json.dumps(rows, indent=2, default=str), "application/json", f"journal_{stamp}.json"
