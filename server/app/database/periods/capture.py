"""
database/periods/capture.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~
Capture modes (step 7a of the long-term refactor; plans/LONG_TERM_CAPTURE.md).

A period holds a `capture_mode`; the mode says how often each source is *expected* to arrive, so the checks that judge
"is capture working?" do not cry wolf when the way of living changes.

  full   Today's behaviour, the default: the editable settings decide every number.
  light  Home: location still at full rate (Overland kept), the Shortcuts location backfill hourly, and a weekly
         Health Auto Export check is enough.

The server only *expects*; it never changes what the phone sends. An unknown or empty mode counts as full (logged once
per call site), so a typo can never loosen a check. Everything here is read-only and never raises.
"""
import logging
import sqlite3
from dataclasses import dataclass, asdict
from typing import Optional

from config import general
from database.periods import accessor

logger = logging.getLogger(__name__)

MODES = ("full", "light")
DEFAULT_MODE = "full"

LIGHT_SHORTCUTS_INTERVAL_MINUTES = 60
LIGHT_HEALTH_STALE_HOURS = 168          # a weekly check is enough at home


@dataclass(frozen=True)
class CapturePolicy:
    mode: str                           # the mode in force (an unknown stored mode shows as "full")
    overland_points_per_hour: float     # expected Overland points per waking hour (coverage denominator)
    shortcuts_interval_minutes: int     # expected spacing of the Shortcuts location backfill; 0 = off
    health_stale_hours: float           # a Health Auto Export upload older than this is stale

    def as_dict(self) -> dict:
        return asdict(self)


def normalise_mode(mode: Optional[str]) -> str:
    m = (mode or "").strip().lower()
    if m in MODES:
        return m
    if m:
        logger.warning("Unknown capture_mode %r: treating it as %r", mode, DEFAULT_MODE)
    return DEFAULT_MODE


def policy_for_mode(mode: Optional[str]) -> CapturePolicy:
    """The expectations of a mode. `full` reads the editable settings, so it matches the behaviour from before modes."""
    m = normalise_mode(mode)
    overland = float(general.EXPECTED_POINTS_PER_HOUR)
    stale = float(general.HEALTH_UPLOAD_STALE_HOURS)
    if m == "light":
        return CapturePolicy("light", overland, LIGHT_SHORTCUTS_INTERVAL_MINUTES, max(stale, LIGHT_HEALTH_STALE_HOURS))
    return CapturePolicy("full", overland, 30, stale)


def capture_policy_for(day: Optional[str] = None, conn: Optional[sqlite3.Connection] = None) -> CapturePolicy:
    """Policy of the period containing `day` (YYYY-MM-DD), else of the current period; full when there is none."""
    try:
        p = accessor.period_for(day, conn) if day else accessor.get_current_period(conn)
    except Exception as e:
        logger.warning("capture policy: could not read periods (%s); using %s", e, DEFAULT_MODE)
        p = None
    return policy_for_mode(p.capture_mode if p else None)
