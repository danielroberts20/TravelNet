"""An invented trip for the location model tests: bases, moves, visits and GPS. No real places; later items extend it.

The owner sleeps at a base, goes to one of two places near it on most days, and moves to the next base every
BASE_NIGHTS days. Everything is in UTC and set in open ocean in 2030.
"""
from __future__ import annotations

import random
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta

START = date(2030, 1, 1)
BASES = ((10.00, -150.00), (12.00, -148.00), (14.00, -146.00))
BASE_NIGHTS = 20
STEP_MINUTES = 30


@dataclass
class Trip:
    places: list[dict] = field(default_factory=list)     # id, label, lat, lon
    visits: list[dict] = field(default_factory=list)     # place_id, arrived_at, departed_at
    gps: list[dict] = field(default_factory=list)        # timestamp, lat, lon, speed, motion
    days: list[dict] = field(default_factory=list)       # date, base_id, moved (changed base that day)


def _ts(day: date, minutes: int) -> str:
    return (datetime(day.year, day.month, day.day) + timedelta(minutes=minutes)).strftime("%Y-%m-%dT%H:%M:%SZ")


def make_trip(n_days: int = 60, seed: int = 7) -> Trip:
    rng = random.Random(seed)
    trip = Trip()
    for b, (lat, lon) in enumerate(BASES):
        for offset, label in enumerate(("base", "cafe", "park")):
            trip.places.append({"id": b * 3 + offset + 1, "label": f"invented {label} {b + 1}",
                                "lat": lat + offset * 0.01, "lon": lon + offset * 0.008})
    for i in range(n_days):
        day = START + timedelta(days=i)
        base = (i // BASE_NIGHTS) % len(BASES)
        home = trip.places[base * 3]
        out = trip.places[base * 3 + rng.choice((1, 2))] if rng.random() < 0.8 else None
        leave, back = 9 * 60 + rng.randrange(4) * STEP_MINUTES, 17 * 60 + rng.randrange(6) * STEP_MINUTES
        trip.days.append({"date": day.isoformat(), "base_id": home["id"], "moved": i > 0 and i % BASE_NIGHTS == 0})
        for minute in range(0, 24 * 60, STEP_MINUTES):
            here = out if out and leave <= minute < back else home
            travelling = bool(out) and minute in (leave, back)
            trip.gps.append({"timestamp": _ts(day, minute), "lat": here["lat"] + rng.gauss(0, 0.00005),
                             "lon": here["lon"] + rng.gauss(0, 0.00005), "speed": 1.4 if travelling else 0.0,
                             "motion": "walking" if travelling else "stationary"})
        if out:
            trip.visits.append({"place_id": out["id"], "arrived_at": _ts(day, leave), "departed_at": _ts(day, back)})
    return trip


def load(conn, trip: Trip) -> None:
    """Write the trip into location_overland, known_places and place_visits (the tables must exist)."""
    conn.executemany("INSERT INTO location_overland (device_id, timestamp, latitude, longitude, speed, motion) "
                     "VALUES ('invented', :timestamp, :lat, :lon, :speed, :motion)", trip.gps)
    first = trip.gps[0]["timestamp"]
    conn.executemany("INSERT INTO known_places (id, label, latitude, longitude, first_seen) VALUES (?, ?, ?, ?, ?)",
                     [(p["id"], p["label"], p["lat"], p["lon"], first) for p in trip.places])
    conn.executemany("INSERT INTO place_visits (known_place_id, arrived_at, departed_at) "
                     "VALUES (:place_id, :arrived_at, :departed_at)", trip.visits)
    conn.commit()


FIX_SECONDS = 10


def track(start: datetime, at: tuple[float, float], legs) -> list[dict]:
    """A dense invented track from ``at``, heading north, one fix every FIX_SECONDS. Legs:
    ("move", kph, minutes, motion)  steady movement (a negative speed comes back south)
    ("still", minutes)              fixes that stay put
    ("silent", minutes, kph)        no fixes while the position moves on at kph
    """
    lat, lon = at
    now, out = start, []

    def fix(speed: float, motion: str | None):
        out.append({"timestamp": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "lat": lat, "lon": lon,
                    "speed": speed, "altitude": 20.0, "motion": motion})

    for leg in legs:
        if leg[0] == "silent":
            now += timedelta(minutes=leg[1])
            lat += leg[2] / 3.6 * leg[1] * 60 / 111_195
            continue
        kph, minutes, motion = (leg[1], leg[2], leg[3]) if leg[0] == "move" else (0, leg[1], '["stationary"]')
        for _ in range(int(minutes * 60 / FIX_SECONDS)):
            now += timedelta(seconds=FIX_SECONDS)
            lat += kph / 3.6 * FIX_SECONDS / 111_195
            fix(abs(kph) / 3.6, motion)
    return out
