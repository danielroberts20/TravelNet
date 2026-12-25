"""
ml/location/novelty/model.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Movement novelty: how much of a day was new ground. A count over grid squares of about 100 m, nothing is trained.
Pure: nothing from database, config or notifications.

A day's distinct squares are split by how many earlier days had been in that square or one of its 8 neighbours:
  new         none (this share is the day's novelty score)
  occasional  1 to 4
  routine     5 or more
The neighbours count so that GPS jitter does not make a familiar spot look rarer than it is.

The simple method beside it skips the neighbours: a square is new when that exact square has not been seen.

Frames: `cells` (date, lat_i, lon_i, n_points) holds every day seen so far and `window` (date) the days to rewrite.
"""
from __future__ import annotations

import math

CELL_DEG = 0.0009               # about 100 m of latitude
ROUTINE_DAYS = 5
WARMUP_DAYS = 28                # early days score high only because tracking had just begun
NEW, OCCASIONAL, ROUTINE = "new", "occasional", "routine"


def lon_step(lat_i: int) -> float:
    """Degrees of longitude across a square in this row, so a square stays about 100 m wide away from the equator."""
    return CELL_DEG / max(math.cos(math.radians((lat_i + 0.5) * CELL_DEG)), 0.01)


def cell(lat: float, lon: float) -> tuple[int, int]:
    lat_i = math.floor(lat / CELL_DEG)
    return lat_i, math.floor(lon / lon_step(lat_i))


def neighbourhood(lat_i: int, lon_i: int) -> list[tuple[int, int]]:
    """The square and the 8 around it. Each row has its own longitude step, so the columns in the rows above and
    below are found from the square's centre, not from lon_i. The 180th meridian is not stitched: the trip does not cross it."""
    centre = (lon_i + 0.5) * lon_step(lat_i)
    out = []
    for row in (lat_i - 1, lat_i, lat_i + 1):
        step = lon_step(row)
        for offset in (-step, 0.0, step):
            out.append((row, math.floor((centre + offset) / step)))
    return out


def _days(cells) -> dict[str, list[tuple[int, int, int]]]:
    out: dict[str, list] = {}
    for date, lat_i, lon_i, n in zip(cells["date"], cells["lat_i"], cells["lon_i"], cells["n_points"]):
        out.setdefault(str(date), []).append((int(lat_i), int(lon_i), int(n)))
    return out


def shares(cells, window: set[str], around=neighbourhood) -> dict[str, dict[str, float]]:
    """{date: {new, occasional, routine}} for the days in `window`, each from the days before it only."""
    seen: dict[tuple[int, int], set[str]] = {}      # square -> its first ROUTINE_DAYS days, which is all that counts
    out = {}
    for date, squares in sorted(_days(cells).items()):
        if date in window:
            counts = {NEW: 0, OCCASIONAL: 0, ROUTINE: 0}
            for lat_i, lon_i, _ in squares:
                earlier: set[str] = set()
                for near in around(lat_i, lon_i):
                    earlier |= seen.get(near, set())
                    if len(earlier) >= ROUTINE_DAYS:
                        break
                counts[ROUTINE if len(earlier) >= ROUTINE_DAYS else OCCASIONAL if earlier else NEW] += 1
            out[date] = {k: v / len(squares) for k, v in counts.items()}
        for lat_i, lon_i, _ in squares:
            days = seen.setdefault((lat_i, lon_i), set())
            if len(days) < ROUTINE_DAYS:
                days.add(date)
    return out


def _cell_rows(frames) -> list[dict]:
    """One row per day of the window, empty days included, for the model's own table."""
    by_day = _days(frames["cells"])
    return [{"date": str(d), "cells": by_day.get(str(d), [])} for d in frames["window"]["date"]]


def predict(artefact, frames) -> list[dict]:
    found = shares(frames["cells"], {str(d) for d in frames["window"]["date"]})
    return [{"ts_key": d, "key": key, "value": value}
            for d, split in found.items() for key, value in split.items()] + _cell_rows(frames)


def simple(frames) -> list[dict]:
    found = shares(frames["cells"], {str(d) for d in frames["window"]["date"]}, around=lambda a, b: [(a, b)])
    return [{"ts_key": d, "key": NEW, "value": split[NEW]} for d, split in found.items()] + _cell_rows(frames)


def score(predicted, actual) -> dict:
    """Required by the framework. A count has no later outcome, so nothing is ever scored."""
    return {"mae": sum(abs(p - a) for p, a in zip(predicted, actual)) / len(actual)}
