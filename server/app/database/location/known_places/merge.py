"""
database/location/known_places/merge.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Merge several known places into one larger parent place.

Used when one real place was detected as several overlapping known places
(a camp, a campus). In one transaction:

  1. create the parent known place (label, centre, own radius);
  2. turn each merged place into a sub-place of the parent (its label and
     centre; its own radius if it had one, else the sub-place default, or the
     radius the caller chose for it);
  3. move the merged places' active sub-places to the parent;
  4. stitch the merged places' cleaned visits into parent visits: visits that
     overlap or are at most LOCATION_MERGE_STITCH_GAP_MINS apart become one;
     an open visit keeps the stitched visit open;
  5. mark every old visit ``superseded_by`` its new visit, and record it as a
     'merge' row in visit_sub_places (so the history keeps which part of the
     place you were in, and when); active visit_sub_places rows of old visits
     are copied to the new visit;
  6. soft-delete the merged places with ``merged_into`` set.

Nothing is deleted (immutability convention). ``plan_merge`` is pure and is
what a dry run returns.
"""

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Optional

from config import general
from database.connection import get_conn, to_iso_str
from database.location.geocoding import get_place_id
from database.location.sub_places.table import DEFAULT_RADIUS_M as SUB_DEFAULT_RADIUS_M
from database.location.visit_sub_places.table import VisitSubPlaceRecord, insert_with, duration_between

MAX_SUB_PLACE_RADIUS_M = 500


class MergeError(Exception):
    """The merge request is invalid (unknown, deleted or repeated places)."""


def _dt(ts: str) -> datetime:
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))


@dataclass
class StitchedVisit:
    arrived_at: str
    departed_at: Optional[str]          # None = still open
    members: list = field(default_factory=list)   # old visit dicts

    @property
    def duration_mins(self) -> Optional[int]:
        return duration_between(self.arrived_at, self.departed_at)


def stitch_visits(visits: list[dict], gap_mins: float) -> list[StitchedVisit]:
    """Group visits (any order) into stitched visits. Pure."""
    out: list[StitchedVisit] = []
    gap = timedelta(minutes=gap_mins)
    for v in sorted(visits, key=lambda v: v["arrived_at"]):
        cur = out[-1] if out else None
        if cur is not None and (cur.departed_at is None or _dt(v["arrived_at"]) <= _dt(cur.departed_at) + gap):
            cur.members.append(v)
            if cur.departed_at is not None:
                if v["departed_at"] is None:
                    cur.departed_at = None
                elif _dt(v["departed_at"]) > _dt(cur.departed_at):
                    cur.departed_at = v["departed_at"]
            continue
        out.append(StitchedVisit(v["arrived_at"], v["departed_at"], [v]))
    return out


def _load(conn, place_ids: list[int]):
    if not place_ids or len(set(place_ids)) != len(place_ids):
        raise MergeError("place_ids must be a non-empty list without repeats")
    marks = ",".join("?" * len(place_ids))
    places = {r["id"]: dict(r) for r in conn.execute(
        f"SELECT id, label, latitude, longitude, radius_m, first_seen, deleted_at FROM known_places WHERE id IN ({marks})",
        place_ids).fetchall()}
    missing = [i for i in place_ids if i not in places or places[i]["deleted_at"]]
    if missing:
        raise MergeError(f"unknown or deleted place(s): {missing}")
    visits = [dict(r) for r in conn.execute(
        f"SELECT id, known_place_id, arrived_at, departed_at FROM place_visits_cleaned WHERE known_place_id IN ({marks})",
        place_ids).fetchall()]
    subs = conn.execute(
        f"SELECT COUNT(*) FROM sub_places WHERE known_place_id IN ({marks}) AND archived_at IS NULL",
        place_ids).fetchone()[0]
    return places, visits, subs


def merge_places(place_ids: list[int], label: str, latitude: float, longitude: float, radius_m: int,
                 notes: Optional[str] = None, sub_place_radii: Optional[dict] = None,
                 dry_run: bool = False) -> dict:
    """Merge ``place_ids`` into a new parent place. Returns a summary (and ``parent_id`` unless dry run)."""
    sub_place_radii = {int(k): int(v) for k, v in (sub_place_radii or {}).items()}
    with get_conn(read_only=True) as conn:
        places, visits, moved_subs = _load(conn, place_ids)
    stitched = stitch_visits(visits, general.LOCATION_MERGE_STITCH_GAP_MINS)
    summary = {
        "places_merged": len(place_ids),
        "sub_places_created": len(place_ids),
        "sub_places_moved": moved_subs,
        "visits_before": len(visits),
        "visits_after": len(stitched),
        "open_visit": any(s.departed_at is None for s in stitched),
        "dry_run": dry_run,
    }
    if dry_run:
        return summary

    geo_place_id = get_place_id(latitude, longitude)   # own connection: it commits
    now = to_iso_str(datetime.now(timezone.utc))
    closed = [s for s in stitched if s.departed_at is not None]
    first_seen = min(p["first_seen"] for p in places.values())

    with get_conn() as conn:   # one transaction: commits on success, rolls back on any error
        # Re-check inside the write transaction (a place could have been deleted meanwhile).
        places, visits_now, _ = _load(conn, place_ids)
        if len(visits_now) != len(visits):
            raise MergeError("the places' visits changed while merging; try again")

        parent_id = conn.execute("""
            INSERT INTO known_places (label, notes, latitude, longitude, radius_m, place_id, first_seen,
                                      last_visited, visit_count, total_time_mins)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (label, notes, latitude, longitude, radius_m, geo_place_id, first_seen,
              stitched[-1].arrived_at if stitched else None, len(stitched),
              sum(s.duration_mins or 0 for s in closed))).lastrowid

        sub_for_place = {}
        for pid in place_ids:
            p = places[pid]
            r = sub_place_radii.get(pid) or p["radius_m"] or SUB_DEFAULT_RADIUS_M
            sub_for_place[pid] = conn.execute("""
                INSERT INTO sub_places (known_place_id, name, notes, latitude, longitude, radius_m, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            """, (parent_id, p["label"] or f"Place {pid}", f"Merged from known place {pid}",
                  p["latitude"], p["longitude"], min(int(r), MAX_SUB_PLACE_RADIUS_M), now)).lastrowid

        marks = ",".join("?" * len(place_ids))
        conn.execute(f"UPDATE sub_places SET known_place_id = ? WHERE known_place_id IN ({marks}) AND archived_at IS NULL",
                     (parent_id, *place_ids))

        open_visit_id = None
        for s in stitched:
            new_id = conn.execute("""
                INSERT INTO place_visits (known_place_id, arrived_at, departed_at, duration_mins, notes)
                VALUES (?, ?, ?, ?, ?)
            """, (parent_id, s.arrived_at, s.departed_at, s.duration_mins,
                  f"Stitched from {len(s.members)} visit(s) when places were merged")).lastrowid
            if s.departed_at is None:
                open_visit_id = new_id
            for old in s.members:
                conn.execute("UPDATE place_visits SET superseded_by = ? WHERE id = ?", (new_id, old["id"]))
                insert_with(conn, VisitSubPlaceRecord(
                    visit_id=new_id, sub_place_id=sub_for_place[old["known_place_id"]], source="merge",
                    arrived_at=old["arrived_at"], departed_at=old["departed_at"]))
                for row in conn.execute("""
                    SELECT sub_place_id, arrived_at, departed_at, source FROM visit_sub_places
                    WHERE visit_id = ? AND removed_at IS NULL
                """, (old["id"],)).fetchall():
                    insert_with(conn, VisitSubPlaceRecord(
                        visit_id=new_id, sub_place_id=row["sub_place_id"], source=row["source"],
                        arrived_at=row["arrived_at"], departed_at=row["departed_at"]))

        if open_visit_id is not None:
            conn.execute("UPDATE known_places SET current_visit_id = ? WHERE id = ?", (open_visit_id, parent_id))
        conn.execute(f"""
            UPDATE known_places SET deleted_at = ?, merged_into = ?, current_visit_id = NULL
            WHERE id IN ({marks})
        """, (now, parent_id, *place_ids))

    summary["parent_id"] = parent_id
    return summary
