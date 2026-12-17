"""
database/location/noise/tier3.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Database side of tier-3 noise detection and track smoothing. The maths is in kalman.py.

``run_window(start, end)`` reprocesses one UTC window: it loads the fixes (plus an hour of warm-up before the
window), runs the two-way Kalman gate, and then, depending on TIER3_MODE:

  off     nothing happens
  shadow  the smoothed track is written, but no noise flags: the result only counts what would be flagged
  live    tier-3 flags (reason 'kalman_gate') are written as well, replacing any tier-3 flags already in the window

Tier-1 and tier-2 fixes are left out of the filter's input (they are already noise). The window is rebuilt from
scratch each time, so the result does not depend on how often it runs, and a changed setting is applied by running
the window again (``backfill`` for history).
"""

import argparse
import logging
from datetime import datetime, timedelta, timezone

from config import general
from database.connection import get_conn
from database.location.noise.kalman import Params, effective_accuracy, flag_outliers, sigma_a, smooth

logger = logging.getLogger(__name__)

WARMUP_S = 3600
REASON = "kalman_gate"


def _epoch(ts: str) -> float:
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()


def _iso(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def params_from_config() -> Params:
    return Params(
        chi2=float(general.TIER3_CHI2),
        min_dev_m=float(general.TIER3_MIN_DEVIATION_M),
        gap_s=float(general.TIER3_GAP_S),
        reset_after=int(general.TIER3_RESET_AFTER),
    )


def load_fixes(conn, start_iso: str, end_iso: str):
    """Fixes from WARMUP_S before ``start_iso`` up to ``end_iso`` that tiers 1 and 2 did not flag, oldest first.
    Returns (ids, timestamps, fixes) as parallel lists; ``fixes`` is what kalman.py takes."""
    lo = _iso(_epoch(start_iso) - WARMUP_S)
    rows = conn.execute(
        """
        SELECT o.id, o.timestamp, o.latitude, o.longitude, o.horizontal_accuracy, o.speed, o.motion
        FROM location_overland o
        WHERE o.timestamp >= ? AND o.timestamp < ?
          AND NOT EXISTS (SELECT 1 FROM location_noise n WHERE n.overland_id = o.id AND n.tier IN (1, 2))
        ORDER BY o.timestamp
        """,
        (lo, end_iso),
    ).fetchall()
    ids, stamps, fixes = [], [], []
    for r in rows:
        ids.append(r["id"])
        stamps.append(r["timestamp"])
        fixes.append((_epoch(r["timestamp"]), r["latitude"], r["longitude"],
                      effective_accuracy(r["horizontal_accuracy"], r["speed"]), sigma_a(r["motion"], r["speed"])))
    return ids, stamps, fixes


def compute_window(conn, start_iso: str, end_iso: str, params: Params | None = None) -> dict:
    """Read-only: what tier 3 would flag and smooth in [start, end). Nothing is written."""
    p = params or params_from_config()
    ids, stamps, fixes = load_fixes(conn, start_iso, end_iso)
    flagged, breaks = flag_outliers(fixes, p)
    smoothed = smooth(fixes, flagged, breaks, p)
    t0 = _epoch(start_iso)
    in_window = [i for i in range(len(fixes)) if fixes[i][0] >= t0]
    return {
        "ids": ids, "stamps": stamps,
        "points": len(in_window),
        "flagged": sorted(ids[i] for i in flagged if fixes[i][0] >= t0),
        "smoothed": [(ids[i], *smoothed[i]) for i in in_window if i in smoothed],
        "breaks": len(breaks),
    }


def apply_window(start_iso: str, end_iso: str, flagged_ids: list[int], smoothed: list[tuple], write_flags: bool) -> None:
    """Replace the derived rows in [start, end) in one transaction."""
    with get_conn() as conn:
        conn.execute("DELETE FROM location_track_smoothed WHERE overland_id IN "
                     "(SELECT id FROM location_overland WHERE timestamp >= ? AND timestamp < ?)", (start_iso, end_iso))
        conn.executemany(
            "INSERT OR REPLACE INTO location_track_smoothed (overland_id, latitude, longitude, speed_ms, snapped)"
            " VALUES (?, ?, ?, ?, ?)",
            [(i, lat, lon, spd, int(snap)) for (i, lat, lon, spd, snap) in smoothed],
        )
        if write_flags:
            conn.execute("DELETE FROM location_noise WHERE tier = 3 AND overland_id IN "
                         "(SELECT id FROM location_overland WHERE timestamp >= ? AND timestamp < ?)",
                         (start_iso, end_iso))
            conn.executemany(
                "INSERT OR IGNORE INTO location_noise (overland_id, tier, reason) VALUES (?, 3, ?)",
                [(i, REASON) for i in flagged_ids],
            )


def run_window(start_iso: str, end_iso: str, mode: str | None = None, dry_run: bool = False) -> dict:
    mode = mode or general.TIER3_MODE
    if mode not in ("shadow", "live"):
        return {"mode": mode, "points": 0, "flagged": 0, "smoothed": 0}
    with get_conn(read_only=True) as conn:
        res = compute_window(conn, start_iso, end_iso)
    if not dry_run:
        apply_window(start_iso, end_iso, res["flagged"], res["smoothed"], write_flags=(mode == "live"))
    verb = "flagged" if mode == "live" and not dry_run else "would flag"
    logger.info("Tier 3 [%s]: %s %d of %d point(s) in %s..%s; smoothed %d",
                mode, verb, len(res["flagged"]), res["points"], start_iso, end_iso, len(res["smoothed"]))
    return {"mode": mode, "points": res["points"], "flagged": len(res["flagged"]),
            "smoothed": len(res["smoothed"]), "flagged_ids": res["flagged"]}


def recent_window(now: datetime | None = None) -> tuple[str, str]:
    """The window the nightly flow reprocesses: the last TIER3_REPROCESS_HOURS up to now."""
    now = now or datetime.now(timezone.utc)
    return _iso((now - timedelta(hours=int(general.TIER3_REPROCESS_HOURS))).timestamp()), _iso(now.timestamp() + 1)


def backfill(start_iso: str, end_iso: str, step_hours: int = 24, mode: str | None = None, dry_run: bool = False) -> dict:
    """Run run_window over [start, end) in step_hours chunks. Chunks do not overlap in what they write."""
    t, end = _epoch(start_iso), _epoch(end_iso)
    total = {"points": 0, "flagged": 0, "smoothed": 0}
    while t < end:
        nxt = min(t + step_hours * 3600, end)
        r = run_window(_iso(t), _iso(nxt), mode=mode, dry_run=dry_run)
        for k in total:
            total[k] += r[k]
        t = nxt
    return total


if __name__ == "__main__":   # docker exec travelnet python -m database.location.noise.tier3 --since ... --until ...
    ap = argparse.ArgumentParser(description="Reprocess tier-3 noise and the smoothed track for a window.")
    ap.add_argument("--since", required=True, help="UTC start, e.g. 2026-06-10T00:00:00Z")
    ap.add_argument("--until", required=True, help="UTC end (exclusive)")
    ap.add_argument("--mode", choices=["shadow", "live"], help="override TIER3_MODE for this run")
    ap.add_argument("--dry-run", action="store_true", help="count only, write nothing")
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO)
    print(backfill(a.since, a.until, mode=a.mode, dry_run=a.dry_run))
