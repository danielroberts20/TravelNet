"""
database/migrations/backfill_visit_sub_places.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Attribute sub-places to past visits from GPS (the same rule as when a visit
closes: sub_places/attribution.py). Only closed, cleaned visits of places that
have at least one active sub-place with coordinates are scanned, and a visit
that already has 'auto' rows is skipped, so the script can be re-run.

Dry run by default: prints what it would add and writes nothing.

    python -m database.migrations.backfill_visit_sub_places            # dry run
    python -m database.migrations.backfill_visit_sub_places --apply    # write 'auto' rows
"""

import argparse
import collections

from database.connection import get_conn
from database.location.sub_places.attribution import attribute_visit


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--apply", action="store_true", help="write rows (default: dry run)")
    args = ap.parse_args(argv)

    with get_conn(read_only=True) as conn:
        visits = [r["id"] for r in conn.execute("""
            SELECT pv.id FROM place_visits_cleaned pv
            WHERE pv.departed_at IS NOT NULL
              AND EXISTS (SELECT 1 FROM sub_places sp
                          WHERE sp.known_place_id = pv.known_place_id
                            AND sp.archived_at IS NULL AND sp.latitude IS NOT NULL)
              AND NOT EXISTS (SELECT 1 FROM visit_sub_places v
                              WHERE v.visit_id = pv.id AND v.source = 'auto')
            ORDER BY pv.arrived_at
        """).fetchall()]

    per_sub = collections.Counter()
    touched = 0
    for vid in visits:
        found = attribute_visit(vid, mode="live" if args.apply else "shadow")
        touched += bool(found)
        for f in found:
            per_sub[f["name"]] += 1
    verb = "added" if args.apply else "would add"
    print(f"{len(visits)} visit(s) scanned; {touched} touched a sub-place; "
          f"{sum(per_sub.values())} stretch(es) {verb}")
    for name, n in per_sub.most_common():
        print(f"  {n:4d}  {name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
