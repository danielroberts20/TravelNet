"""
database/journal/rules.py
~~~~~~~~~~~~~~~~~~~~~~~~~
The journal rules that depend on the period a day falls in (step 3 of the long-term refactor).

  cadence       'daily'  every day is expected (the trip)
                'weekly' one entry covers its Monday-Sunday week (home)
                'off'    nothing is expected, no reminders
  retro_days    a single-day retro entry counts only if written within this many days of the day

A period's `journal_retro_days` wins; empty means the global JOURNAL_RETRO_COUNT_DAYS passed in by the caller.
A day outside every period gets the default: daily, with the caller's retro value. That keeps databases and tests
without a periods table behaving exactly as before.
"""
from dataclasses import dataclass
from datetime import date
from typing import Optional

from database.periods.accessor import Period


@dataclass(frozen=True)
class DayRule:
    cadence: str
    retro_days: int


def rule_for(periods: list[Period], day: date, default_retro: int) -> DayRule:
    iso = day.isoformat()
    hit: Optional[Period] = None
    for p in periods:                       # periods are ordered by start; the latest start that contains the day wins
        if p.contains(iso):
            hit = p
    if hit is None:
        return DayRule("daily", default_retro)
    retro = hit.journal_retro_days if hit.journal_retro_days is not None else default_retro
    return DayRule(hit.journal_cadence, retro)
