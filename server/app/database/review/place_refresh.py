"""
database/review/place_refresh.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Brings the Location cards up to date after places change, without waiting for the nightly scan.

``place_changes`` (filled by triggers) says which places changed. Once nothing new has arrived for ``QUIET_SECS``, one
pass rescans those places and their neighbours, then empties the rows it covered. It runs as a thread in the Prefect
worker, started by ``deployments.py``, never in the API: reading a busy place's GPS fixes takes several seconds of CPU,
which would slow every Dashboard request made at the same time.

Answered and dismissed cards are not touched. A card that an earlier scan closed by itself comes back if it applies
again.
"""

import logging
import sqlite3
import threading
import time
from contextlib import closing
from datetime import datetime, timedelta, timezone

from config import general
from config.editable import load_overrides
from database.connection import get_conn
from util import haversine_m

logger = logging.getLogger("place_refresh")

QUIET_SECS = 20          # wait for a run of edits to finish
MAX_WAIT_SECS = 120      # but not for ever
POLL_SECS = 5
STALE_SECS = 600         # a change older than this is no longer reported as "updating"
RETRY_SECS = 300         # after a failed pass

# Kinds no finder rewrites here, whose text can name a place.
_REEXPLAIN = ("ml_journey_mode", "unnamed_place", "suspicious_jump")


def _stamp(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def _has_table(conn) -> bool:
    return conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'place_changes'").fetchone() is not None


def updating(conn, now: datetime | None = None) -> bool:
    """True while a recent change is still waiting to be worked through."""
    if not _has_table(conn):
        return False
    since = _stamp((now or datetime.now(timezone.utc)) - timedelta(seconds=STALE_SECS))
    return conn.execute("SELECT 1 FROM place_changes WHERE changed_at >= ? LIMIT 1", (since,)).fetchone() is not None


def due(conn, now: datetime | None = None) -> int | None:
    """The newest change to work through now, or None if there is nothing or edits are still arriving."""
    if not _has_table(conn):
        return None
    last, newest, oldest = conn.execute("SELECT MAX(id), MAX(changed_at), MIN(changed_at) FROM place_changes").fetchone()
    if last is None:
        return None
    now = now or datetime.now(timezone.utc)
    quiet = newest <= _stamp(now - timedelta(seconds=QUIET_SECS))
    waited = oldest <= _stamp(now - timedelta(seconds=MAX_WAIT_SECS))
    return last if quiet or waited else None


def affected(conn, changes: list) -> set[int]:
    """The changed places, their neighbours old and new, and the other half of any open overlap card about them."""
    from database.review import sub_place_scan
    places = sub_place_scan._places(conn)
    changed = {c["place_id"] for c in changes}
    out = set(changed)
    for c in changes:
        if c["latitude"] is None:
            continue
        reach = max(c["radius_m"] or general.LOCATION_CHANGE_RADIUS_M, sub_place_scan.PIN_NEIGHBOUR_M)
        out |= {p["id"] for p in places
                if haversine_m(p["latitude"], p["longitude"], c["latitude"], c["longitude"]) < p["radius_m"] + reach}
    for (key,) in conn.execute("SELECT ref_key FROM review_queue WHERE domain = 'location' AND kind = 'place_overlap' "
                               "AND status = 'open'").fetchall():
        pair = {int(x) for x in key.split("|")}
        if pair & changed:
            out |= pair
    return out


def refresh(conn, last: int) -> dict:
    """One pass over the changes up to ``last``. They stay queued if anything fails."""
    from database.review import location_scan, ml_cluster_suggestion, ml_place_type, service, sub_place_scan
    changes = conn.execute("SELECT place_id, latitude, longitude, radius_m FROM place_changes WHERE id <= ?",
                           (last,)).fetchall()
    places = affected(conn, changes)
    result = {"places": len(places), "scan": sub_place_scan.scan(conn, only=places)}
    result["unnamed"] = location_scan.scan_unnamed_places(conn)
    conn.commit()
    if general.LOC_PLACE_CLUSTERS_MODE != "off":
        result["clusters"] = ml_cluster_suggestion.raise_cards(conn)
    if general.LOC_PLACE_TYPES_MODE != "off":
        result["place_types"] = ml_place_type.raise_cards(conn)
    marks = ",".join("?" * len(_REEXPLAIN))
    for (item_id,) in conn.execute(f"SELECT id FROM review_queue WHERE domain = 'location' AND status = 'open' "
                                   f"AND kind IN ({marks})", _REEXPLAIN).fetchall():
        try:
            service.annotate(conn, item_id)
        except Exception:
            logger.warning("Could not explain review item %s", item_id, exc_info=True)
    conn.execute("DELETE FROM place_changes WHERE id <= ?", (last,))
    conn.commit()
    return result


def run_once() -> dict | None:
    """Refresh if a pass is due."""
    with closing(get_conn(read_only=True)) as conn:
        last = due(conn)
    if last is None:
        return None
    load_overrides()
    with closing(get_conn()) as conn:
        result = refresh(conn, last)
    logger.info("Location cards refreshed: %s", result)
    return result


def run_forever() -> None:
    while True:
        time.sleep(POLL_SECS)
        try:
            run_once()
        except sqlite3.OperationalError:
            logger.warning("Location card refresh could not use the database; trying again", exc_info=True)
            time.sleep(RETRY_SECS)
        except Exception:
            logger.error("Location card refresh failed; trying again in %d s", RETRY_SECS, exc_info=True)
            time.sleep(RETRY_SECS)


def start_place_refresh() -> threading.Thread:
    t = threading.Thread(target=run_forever, name="place-refresh", daemon=True)
    t.start()
    return t
