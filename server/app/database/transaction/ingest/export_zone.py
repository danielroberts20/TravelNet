"""
database/transaction/ingest/export_zone.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
A Revolut statement writes every time in the phone's timezone at the moment of export: not UTC, and not the zone where
the payment happened. These work out that timezone and turn a statement time back into UTC.
"""
import logging
import sqlite3
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from database.connection import to_iso_str
from database.periods.accessor import home_timezone

logger = logging.getLogger(__name__)

FIX_AGE = timedelta(days=7)    # an older GPS fix says nothing about where the phone is now


def phone_timezone(conn, at: datetime) -> ZoneInfo:
    """The timezone the phone was in at this moment: that of the last GPS fix before it, else the home timezone."""
    try:
        row = conn.execute(
            """SELECT p.timezone FROM location_unified_clean u JOIN places p ON p.id = u.place_id
               WHERE u.timestamp <= ? AND u.timestamp >= ? AND p.timezone IS NOT NULL AND p.timezone != ''
               ORDER BY u.timestamp DESC LIMIT 1""",
            (to_iso_str(at), to_iso_str(at - FIX_AGE))).fetchone()
        return ZoneInfo(row[0] if row else home_timezone(conn, day=at.astimezone(timezone.utc).date().isoformat()))
    except (sqlite3.OperationalError, KeyError, ValueError):
        logger.warning("No timezone for %s, leaving statement times as UTC", at, exc_info=True)
        return ZoneInfo("UTC")


def to_utc(local: str, zone: ZoneInfo) -> str:
    """'2026-02-28 11:56:12' as written in a statement exported in ``zone``, as a UTC timestamp."""
    return to_iso_str(datetime.fromisoformat(local.strip()).replace(tzinfo=zone))
