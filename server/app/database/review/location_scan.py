"""
database/review/location_scan.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Finders that raise Location review items (domain ``location``) into the shared review queue.

    unnamed_place    a known place that has been visited but has no label. Closed automatically once it is
                     named or deleted, so the queue only ever shows places still waiting for a name.
    suspicious_jump  two consecutive recent GPS fixes that imply a speed faster than a jet over a real distance,
                     with no flight on record covering that time. Usually a bad fix the noise tiers missed.

Each finder is idempotent: an item is identified by its ref_key, so running the scan again never duplicates one, and an
item the owner dismissed is never raised again. ``scan`` runs both and is called from the noise flow and from the
Location hub's "Scan now" button (POST /upload/review-queue/scan/location).
"""

import logging
from datetime import datetime, timedelta, timezone

from database.connection import get_conn
from database.review.queue import STATUS_RESOLVED, table as queue
from util import haversine_m, parse_ts

logger = logging.getLogger(__name__)

JUMP_DAYS = 3                  # how far back the jump finder looks
JUMP_SPEED_MS = 300.0          # about 1080 km/h: faster than an airliner cruises
JUMP_MIN_DIST_M = 20_000.0     # shorter hops are GPS wobble, not a jump worth a human glance
JUMP_MAX_ITEMS = 50            # per scan, so one bad day cannot flood the queue


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _table_exists(conn, name: str) -> bool:
    return conn.execute("SELECT 1 FROM sqlite_master WHERE name = ?", (name,)).fetchone() is not None


def scan_unnamed_places(conn) -> dict:
    """Raise an item for each visited place with no label, and close items whose place has since been named."""
    if not _table_exists(conn, "known_places"):
        return {"raised": 0, "closed": 0}
    rows = conn.execute(
        """
        SELECT k.id, k.latitude, k.longitude, k.visit_count, k.total_time_mins, k.last_visited,
               COALESCE(NULLIF(p.locality, ''), NULLIF(p.city, ''), NULLIF(p.suburb, ''), p.country) AS near
        FROM known_places k
        LEFT JOIN places p ON p.id = k.place_id
        WHERE k.deleted_at IS NULL AND k.merged_into IS NULL
          AND (k.label IS NULL OR TRIM(k.label) = '') AND k.visit_count >= 1
        """
    ).fetchall()
    raised = 0
    for r in rows:
        where = f" near {r['near']}" if r["near"] else ""
        item = queue.add(
            "location", "unnamed_place", str(r["id"]), f"Unnamed place{where}",
            {"known_place_id": r["id"], "latitude": r["latitude"], "longitude": r["longitude"],
             "visits": r["visit_count"], "minutes": r["total_time_mins"], "last_visited": r["last_visited"], "near": r["near"]},
            conn=conn,
        )
        raised += item is not None
        if item is not None:
            _explain(conn, item)

    # Close the items for places that now have a name, were deleted or were merged away.
    cur = conn.execute(
        """
        UPDATE review_queue SET status = ?, resolution = 'named or removed', resolved_at = ?
        WHERE domain = 'location' AND kind = 'unnamed_place' AND status = 'open'
          AND NOT EXISTS (
              SELECT 1 FROM known_places k
              WHERE CAST(k.id AS TEXT) = review_queue.ref_key AND k.deleted_at IS NULL AND k.merged_into IS NULL
                AND (k.label IS NULL OR TRIM(k.label) = ''))
        """,
        (STATUS_RESOLVED, _now()),
    )
    return {"raised": raised, "closed": cur.rowcount}


def scan_jumps(conn, now: datetime | None = None, days: int = JUMP_DAYS) -> dict:
    """Raise an item for each recent fix that is impossibly far, too fast, from the fix before it (flights excluded)."""
    if not _table_exists(conn, "location_overland"):
        return {"raised": 0}
    now = now or datetime.now(timezone.utc)
    since = (now - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%SZ")
    has_noise = _table_exists(conn, "location_noise")
    noise = "AND NOT EXISTS (SELECT 1 FROM location_noise n WHERE n.overland_id = o.id)" if has_noise else ""
    rows = conn.execute(
        f"""
        SELECT id, timestamp, latitude, longitude, prev_ts, prev_lat, prev_lon FROM (
            SELECT o.id, o.timestamp, o.latitude, o.longitude,
                   LAG(o.timestamp) OVER (ORDER BY o.timestamp) AS prev_ts,
                   LAG(o.latitude)  OVER (ORDER BY o.timestamp) AS prev_lat,
                   LAG(o.longitude) OVER (ORDER BY o.timestamp) AS prev_lon
            FROM location_overland o
            WHERE o.timestamp >= ? {noise}
        ) WHERE prev_ts IS NOT NULL ORDER BY timestamp
        """,
        (since,),
    ).fetchall()
    flights = []
    if _table_exists(conn, "flights"):
        flights = conn.execute(
            "SELECT departed_at, COALESCE(arrived_at, departed_at) AS arrived_at FROM flights WHERE departed_at >= ?",
            ((now - timedelta(days=days + 2)).strftime("%Y-%m-%dT%H:%M:%SZ"),),
        ).fetchall()
    raised = 0
    for r in rows:
        if raised >= JUMP_MAX_ITEMS:
            break
        dist = haversine_m(r["prev_lat"], r["prev_lon"], r["latitude"], r["longitude"])
        if dist < JUMP_MIN_DIST_M:
            continue
        seconds = (parse_ts(r["timestamp"]) - parse_ts(r["prev_ts"])).total_seconds()
        speed = dist / seconds if seconds > 0 else float("inf")
        if speed <= JUMP_SPEED_MS:
            continue
        if any(f["departed_at"] <= r["timestamp"] and r["prev_ts"] <= f["arrived_at"] for f in flights):
            continue   # a flight is on record for this stretch, so a long fast hop is expected
        item = queue.add(
            "location", "suspicious_jump", str(r["id"]),
            f"GPS jumped {dist / 1000:.0f} km in {max(seconds, 1) / 60:.0f} min",
            {"overland_id": r["id"], "timestamp": r["timestamp"], "from_timestamp": r["prev_ts"],
             "distance_km": round(dist / 1000, 1),
             "speed_kmh": None if speed == float("inf") else round(speed * 3.6),
             "latitude": r["latitude"], "longitude": r["longitude"]},
            conn=conn,
        )
        raised += item is not None
        if item is not None:
            _explain(conn, item)
    return {"raised": raised}


def _explain(conn, item_id: int) -> None:
    """Explain a newly raised item now, so it shows in the list without a backfill. A failure never fails the scan."""
    try:
        from database.review import service
        service.annotate(conn, item_id)
    except Exception:
        logger.warning("Could not explain review item %s", item_id, exc_info=True)


def scan(conn=None) -> dict:
    """Run every Location finder. Safe to call as often as you like."""
    def run(c):
        return {"unnamed_places": scan_unnamed_places(c), "jumps": scan_jumps(c)}

    if conn is not None:
        return run(conn)
    with get_conn() as c:
        return run(c)
