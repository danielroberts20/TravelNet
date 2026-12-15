"""
database/periods/accessor.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Read access to the `periods` table: the one place that answers "what is the
current period?" and "which period is this date in?".

Step 2 of the long-term refactor (plans/LONG_TERM_AUDIT.md). `config.general`
wraps `travel_start_datetime()` as TRAVEL_START_DATE, so every existing reader
keeps working. COUNTRY_DEPARTURE_DATES["UK"] stays the editable source of the
first trip's start until step 6; `sync_travel_start_from_settings()` keeps the
seeded period equal to it.

Nothing here raises when the table is missing or empty (a fresh database, a test,
the first start before init_db): it falls back to the setting. Callers that hold
an open connection pass it in; otherwise a short read-only one is opened.
"""
import logging
import sqlite3
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from config import general
from database.connection import get_conn
from database.periods.table import HOME_DEFAULT_TIMEZONE, SEED_PERIOD_NAME

logger = logging.getLogger(__name__)



@dataclass(frozen=True)
class Period:
    id: Optional[int]           # None for the fallback built from the setting
    name: str
    kind: str                   # 'travel' | 'home' | 'other'
    start_date: str             # YYYY-MM-DD
    end_date: Optional[str]     # None while current
    home_country: Optional[str]
    home_timezone: Optional[str]
    capture_mode: str
    journal_cadence: str = "daily"
    journal_retro_days: Optional[int] = None

    @property
    def start(self) -> date:
        return date.fromisoformat(self.start_date)

    def contains(self, local_date: str) -> bool:
        return self.start_date <= local_date and (self.end_date is None or local_date <= self.end_date)


def _today() -> str:
    return datetime.now(timezone.utc).date().isoformat()


def _setting_start() -> Optional[date]:
    d = general.COUNTRY_DEPARTURE_DATES.get("UK")
    return d.date() if isinstance(d, datetime) else None


def _fallback_periods() -> list[Period]:
    """What the setting alone says: one open-ended travel period. Empty if the setting is unset."""
    start = _setting_start()
    if start is None:
        return []
    return [Period(None, SEED_PERIOD_NAME, "travel", start.isoformat(), None, "GB", HOME_DEFAULT_TIMEZONE, "full")]


def _rows(conn: sqlite3.Connection) -> list[Period]:
    cur = conn.execute("""
        SELECT id, name, kind, start_date, end_date, home_country, home_timezone, capture_mode,
               journal_cadence, journal_retro_days
        FROM periods ORDER BY start_date, id
    """)
    return [Period(*tuple(r)) for r in cur.fetchall()]


def list_periods(conn: Optional[sqlite3.Connection] = None) -> list[Period]:
    """All periods, oldest first. Falls back to the setting when the table is unreadable or empty."""
    try:
        if conn is not None:
            found = _rows(conn)
        else:
            with get_conn(read_only=True) as c:
                found = _rows(c)
    except sqlite3.Error:
        found = []
    return found or _fallback_periods()


def get_period(period_id: int, conn: Optional[sqlite3.Connection] = None) -> Optional[Period]:
    return next((p for p in list_periods(conn) if p.id == period_id), None)


def period_for(local_date: str, conn: Optional[sqlite3.Connection] = None) -> Optional[Period]:
    """The period that contains `local_date` (YYYY-MM-DD), or None (for example before the first period)."""
    hits = [p for p in list_periods(conn) if p.contains(local_date)]
    return hits[-1] if hits else None


def _pick_current(periods: list[Period], today: str) -> Optional[Period]:
    """Containing today, else the next one to start, else the one that ended last."""
    if not periods:
        return None
    inside = [p for p in periods if p.contains(today)]
    if inside:
        return inside[-1]
    upcoming = [p for p in periods if p.start_date > today]
    if upcoming:
        return upcoming[0]
    return periods[-1]


def get_current_period(conn: Optional[sqlite3.Connection] = None, kind: Optional[str] = None,
                       today: Optional[str] = None) -> Optional[Period]:
    """The current period, or with `kind` the current period of that kind. Before the first start this is
    the upcoming one, so the pre-departure days still belong to the trip."""
    periods = list_periods(conn)
    if kind:
        periods = [p for p in periods if p.kind == kind]
    return _pick_current(periods, today or _today())


HOME_MARKER = "home"   # a schedule pin of "home" means the home timezone of the current period


def _valid_zone(name: Optional[str]) -> bool:
    if not name:
        return False
    try:
        ZoneInfo(name)
        return True
    except (ZoneInfoNotFoundError, ValueError):
        return False


def home_timezone(conn: Optional[sqlite3.Connection] = None, day: Optional[str] = None,
                  today: Optional[str] = None) -> str:
    """IANA home timezone: of the period containing `day` (YYYY-MM-DD), else of the current period.

    Falls back to HOME_DEFAULT_TIMEZONE when there is no period, the period sets none, or the name is not a real zone.
    Never raises (it runs inside schedule registration and the daily summary).
    """
    try:
        p = period_for(day, conn) if day else get_current_period(conn, today=today)
    except Exception:
        p = None
    tz = p.home_timezone if p else None
    return tz if _valid_zone(tz) else HOME_DEFAULT_TIMEZONE


def resolve_timezone(value: str) -> str:
    """A schedule's pinned timezone: the marker "home" becomes the home timezone, any IANA name stays as it is."""
    return home_timezone() if value == HOME_MARKER else value


def travel_start_datetime(conn: Optional[sqlite3.Connection] = None) -> Optional[datetime]:
    """Start of the current travel period as a naive midnight datetime: the value TRAVEL_START_DATE has always had."""
    p = get_current_period(conn, kind="travel")
    return datetime(p.start.year, p.start.month, p.start.day) if p else None


def first_period_start(conn: Optional[sqlite3.Connection] = None) -> Optional[datetime]:
    """Start of the earliest period as a naive midnight datetime: where the record begins. The pruning guard and the
    journal day list use it, so a later trip never shortens what they protect or show."""
    periods = list_periods(conn)
    if not periods:
        return None
    s = min(p.start for p in periods)
    return datetime(s.year, s.month, s.day)


def sync_travel_start_from_settings(conn: Optional[sqlite3.Connection] = None) -> bool:
    """Make the seeded period's start equal COUNTRY_DEPARTURE_DATES["UK"]. Returns True if a row changed.

    The setting stays the editable source until step 6. Only the seeded period is touched, and only
    when the dates differ, so a normal start writes nothing. Never raises (the table may not exist yet).
    """
    start = _setting_start()
    if start is None:
        return False
    sql = "UPDATE periods SET start_date = ? WHERE name = ? AND kind = 'travel' AND start_date != ?"
    args = (start.isoformat(), SEED_PERIOD_NAME, start.isoformat())
    try:
        if conn is not None:
            changed = conn.execute(sql, args).rowcount > 0
        else:
            with get_conn() as c:
                changed = c.execute(sql, args).rowcount > 0
    except sqlite3.Error:
        return False
    if changed:
        logger.info("periods: the Travel period now starts %s (COUNTRY_DEPARTURE_DATES)", start)
    return changed
