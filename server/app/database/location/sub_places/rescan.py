"""
database/location/sub_places/rescan.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Work out again, for every closed visit, which sub-places it touched.

Attribution when a visit closes (attribution.py) runs once, so it misses
sub-places added or given coordinates later. This pass re-derives the ``auto``
rows each night and records whether the sub-place of each visit is known.

``plan_visit`` is pure: it compares what the points say with the rows already
there. It never touches ``merge`` or ``manual`` rows, never brings back a row
the owner removed, and marks its own removals ``removed_reason = 'rescan'``.
``rescan`` applies the plans when SUB_PLACE_RESCAN_MODE is 'live'; in 'shadow'
it only reports what it would do.
"""

import logging
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone

from config import general
from database.connection import get_conn, to_iso_str
from database.location.sub_places.attribution import _epoch, find_stretches
from database.location.visit_sub_place_status.table import VisitSubPlaceStatusRecord, upsert_with
from database.location.visit_sub_places.table import VisitSubPlaceRecord, duration_between, insert_with

logger = logging.getLogger(__name__)

NEAR_MISS_M = 25        # a stay this far outside a radius still counts as evidence
AREA_RADIUS_RATIO = 2   # a sub-place this many times wider is an area holding the other, not a rival
MAX_EXAMPLES = 15


@dataclass
class VisitPlan:
    visit_id: int
    status: str
    reason: str | None = None
    add: list[tuple[int, str, str]] = field(default_factory=list)     # (sub_place_id, arrived, departed)
    update: list[tuple[int, str]] = field(default_factory=list)       # (row id, departed)
    revive: list[tuple[int, str]] = field(default_factory=list)       # (row id, departed)
    remove: list[int] = field(default_factory=list)                   # row ids

    @property
    def changes_rows(self) -> bool:
        return bool(self.add or self.update or self.revive or self.remove)


def _overlap_secs(a: tuple[str, str], b: tuple[str, str]) -> float:
    return min(_epoch(a[1]), _epoch(b[1])) - max(_epoch(a[0]), _epoch(b[0]))


def _covered_by(stretch: tuple[str, str], row: dict) -> bool:
    """Does an existing row already speak for this stretch? A row without times speaks for the whole visit."""
    if not row["arrived_at"] or not row["departed_at"]:
        return True
    return _overlap_secs(stretch, (row["arrived_at"], row["departed_at"])) >= 0


def _ambiguous(found: list[tuple[int, str, str]], radius: dict[int, float]) -> set[tuple[int, str, str]]:
    """Stretches that are mostly shared with a rival sub-place of a similar size."""
    out = set()
    for sub, arrived, departed in found:
        length = _epoch(departed) - _epoch(arrived)
        for other, a2, d2 in found:
            if other == sub or max(radius[sub], radius[other]) >= AREA_RADIUS_RATIO * min(radius[sub], radius[other]):
                continue
            if _overlap_secs((arrived, departed), (a2, d2)) > length / 2:
                out.add((sub, arrived, departed))
    return out


def plan_visit(visit: dict, subs: list[dict], points: list[dict], rows: list[dict], *,
               min_dwell_mins: float, exit_tolerance_mins: float,
               max_accuracy_m: float, min_points: int) -> VisitPlan:
    """What the rescan would change for one closed visit.

    ``subs`` are the parent's active sub-places with coordinates, ``points`` the
    visit's points oldest first, ``rows`` all its visit_sub_places rows,
    removed ones included.
    """
    plan = VisitPlan(visit_id=visit["id"], status="unknown")
    subs_by_id = {s["id"]: s for s in subs}
    short = _epoch(visit["departed_at"]) - _epoch(visit["arrived_at"]) < min_dwell_mins * 60
    good = [p for p in points if p.get("accuracy") is None or p["accuracy"] <= max_accuracy_m]
    enough = len(good) >= min_points
    ambiguous: set = set()
    # A sub-place the owner removed from this visit is not evidence for it.
    rejected = {r["sub_place_id"] for r in rows if r["removed_at"] is not None and r["removed_reason"] != "rescan"}

    if enough:
        found = [(s["id"], arrived, departed) for s in subs
                 for arrived, departed in find_stretches(good, s, min_dwell_mins, exit_tolerance_mins)]
        ambiguous = _ambiguous(found, {s["id"]: s["radius_m"] for s in subs})
        settled = [r for r in rows
                   if (r["removed_at"] is None and r["source"] != "auto")
                   or (r["removed_at"] is not None and r["removed_reason"] != "rescan")]
        wanted = {
            (sub, arrived): departed for sub, arrived, departed in found
            if (sub, arrived, departed) not in ambiguous
            and not any(r["sub_place_id"] == sub and _covered_by((arrived, departed), r) for r in settled)
        }
        # Rows of archived sub-places are history: only re-derive the ones that can still be matched.
        mine = {(r["sub_place_id"], r["arrived_at"]): r for r in rows
                if r["source"] == "auto" and r["sub_place_id"] in subs_by_id
                and (r["removed_at"] is None or r["removed_reason"] == "rescan")}
        for key, departed in wanted.items():
            row = mine.get(key)
            if row is None:
                plan.add.append((key[0], key[1], departed))
            elif row["removed_at"] is not None:
                plan.revive.append((row["id"], departed))
            elif row["departed_at"] != departed:
                plan.update.append((row["id"], departed))
        plan.remove = [r["id"] for key, r in mine.items() if r["removed_at"] is None and key not in wanted]

    active = (sum(r["removed_at"] is None for r in rows) - len(plan.remove)
              + len(plan.add) + len(plan.revive))
    if active > 0:
        plan.status = "resolved"
    elif short:
        plan.status = "n/a"
    elif not enough:
        plan.status, plan.reason = "unsure", "too few accurate points"
    elif ambiguous:
        plan.status, plan.reason = "unsure", "two sub-places fit"
    elif any(find_stretches(good, s, min_dwell_mins / 2, exit_tolerance_mins)
             or find_stretches(good, {**s, "radius_m": s["radius_m"] + NEAR_MISS_M},
                               min_dwell_mins, exit_tolerance_mins) for s in subs if s["id"] not in rejected):
        plan.status, plan.reason = "unsure", "nearly matched"
    return plan


def _apply(plan: VisitPlan) -> None:
    now = to_iso_str(datetime.now(timezone.utc))
    with get_conn() as conn:
        # Each statement re-checks the row, so a removal made by hand since it was read still wins.
        for row_id in plan.remove:
            conn.execute("UPDATE visit_sub_places SET removed_at = ?, removed_reason = 'rescan' "
                         "WHERE id = ? AND removed_at IS NULL", (now, row_id))
        for rows, where in ((plan.update, "removed_at IS NULL"), (plan.revive, "removed_reason = 'rescan'")):
            for row_id, departed in rows:
                arrived = conn.execute("SELECT arrived_at FROM visit_sub_places WHERE id = ?", (row_id,)).fetchone()[0]
                conn.execute(f"UPDATE visit_sub_places SET departed_at = ?, duration_mins = ?, removed_at = NULL, "
                             f"removed_reason = NULL WHERE id = ? AND {where}",
                             (departed, duration_between(arrived, departed), row_id))
        for sub, arrived, departed in plan.add:
            insert_with(conn, VisitSubPlaceRecord(visit_id=plan.visit_id, sub_place_id=sub, source="auto",
                                                  arrived_at=arrived, departed_at=departed))
        upsert_with(conn, VisitSubPlaceStatusRecord(plan.visit_id, plan.status, plan.reason))


def rescan(mode: str | None = None) -> dict:
    """Plan every closed visit of a place with sub-places; write the plans only in live mode."""
    mode = mode or general.SUB_PLACE_RESCAN_MODE
    if mode not in ("shadow", "live"):
        return {"mode": "off"}
    totals: Counter = Counter()
    statuses: Counter = Counter()
    examples: list[str] = []
    conn = get_conn(read_only=True)
    try:
        subs: dict[int, list[dict]] = {}
        for r in conn.execute("""
            SELECT id, known_place_id, name, latitude, longitude, radius_m FROM sub_places
            WHERE archived_at IS NULL AND latitude IS NOT NULL AND longitude IS NOT NULL AND radius_m IS NOT NULL
        """):
            subs.setdefault(r["known_place_id"], []).append(dict(r))
        names = {s["id"]: s["name"] for group in subs.values() for s in group}
        dismissed = set()
        if conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'visit_sub_place_status'").fetchone():
            dismissed = {r[0] for r in conn.execute(
                "SELECT visit_id FROM visit_sub_place_status WHERE status = 'dismissed'")}
        visits = [dict(r) for r in conn.execute("""
            SELECT id, known_place_id, arrived_at, departed_at FROM place_visits_cleaned
            WHERE departed_at IS NOT NULL ORDER BY arrived_at
        """) if r["known_place_id"] in subs]

        for visit in visits:
            points = [dict(r) for r in conn.execute("""
                SELECT timestamp, latitude, longitude, accuracy FROM location_unified_clean
                WHERE timestamp BETWEEN ? AND ? ORDER BY timestamp
            """, (visit["arrived_at"], visit["departed_at"]))]
            rows = [dict(r) for r in conn.execute(
                "SELECT * FROM visit_sub_places WHERE visit_id = ?", (visit["id"],))]
            for r in rows:
                r.setdefault("removed_reason", None)
            plan = plan_visit(visit, subs[visit["known_place_id"]], points, rows,
                              min_dwell_mins=general.SUB_PLACE_MIN_DWELL_MINS,
                              exit_tolerance_mins=general.SUB_PLACE_EXIT_TOLERANCE_MINS,
                              max_accuracy_m=general.SUB_PLACE_MAX_ACCURACY_M,
                              min_points=general.LOCATION_MINIMUM_POINTS)
            if visit["id"] in dismissed and plan.status != "resolved":
                plan.status, plan.reason = "dismissed", None
            totals.update(add=len(plan.add), update=len(plan.update), revive=len(plan.revive), remove=len(plan.remove))
            statuses[plan.status] += 1
            if plan.changes_rows:
                totals["visits_changed"] += 1
                if plan.add and len(examples) < MAX_EXAMPLES:
                    what = ", ".join(sorted({names[sub] for sub, _, _ in plan.add}))
                    examples.append(f"visit {visit['id']} on {visit['arrived_at'][:10]}: {what}")
            if mode == "live":
                _apply(plan)
    finally:
        conn.close()

    result = {"mode": mode, "visits": len(visits), "visits_changed": totals["visits_changed"],
              "add": totals["add"], "update": totals["update"], "revive": totals["revive"], "remove": totals["remove"],
              "statuses": dict(statuses), "examples": examples}
    logger.info("Sub-place rescan (%s): %d visit(s), %d would change" if mode == "shadow"
                else "Sub-place rescan (%s): %d visit(s), %d changed", mode, len(visits), totals["visits_changed"])
    return result
