"""
scheduled_tasks/daily_summary/location.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Owns the location and movement columns of daily_summary.

Includes the locality fallback logic: prefers `city` but falls back to
`town` (e.g. Broadchurch) → `village` → `municipality` → `hamlet` →
`suburb`. The `places` table doesn't currently have all these fields —
we read from `display_name` as a backup where needed.
"""
from config.editable import load_overrides
load_overrides()

from datetime import datetime, timedelta

from prefect import flow
from prefect.logging import get_run_logger

from notifications import record_flow_result, notify_on_completion, log_on_success
from scheduled_tasks.daily_summary.base import Domain, closed_after
from config.editable import get_value
from config.general import WAKING_HOURS
from database.periods.capture import capture_policy_for

# ---------------------------------------------------------------------------
# Compute function
# ---------------------------------------------------------------------------

def compute_location_data(conn, ctx: dict) -> dict:
    data = {}
    data.update(_dominant_place(conn, ctx))
    data.update(_movement(conn, ctx))
    data.update(_movement_entropy(conn, ctx))
    data.update(_settling_day(conn, ctx))
    data.update(_novelty(conn, ctx))
    data.update(_travel_phase(conn, ctx))
    data.update(_anomaly(conn, ctx))
    return data


def _travel_phase(conn, ctx: dict) -> dict:
    """The day's trip phase (settled, moving or transit), once the phase rule is live."""
    if get_value("LOC_PHASE_MODE", "shadow") != "live":
        return {"travel_phase": None}
    row = conn.execute("SELECT phase FROM ml_day_facts WHERE date = ?", (ctx["date"],)).fetchone()
    return {"travel_phase": row["phase"] if row else None}


def sync_travel_phase(conn) -> int:
    """Bring older days up to date once the rule is live: it looks back, so a stretch changes days already summarised."""
    if get_value("LOC_PHASE_MODE", "shadow") != "live":
        return 0
    return conn.execute("""
        UPDATE daily_summary SET travel_phase = (SELECT phase FROM ml_day_facts f WHERE f.date = daily_summary.date)
        WHERE EXISTS (SELECT 1 FROM ml_day_facts f WHERE f.date = daily_summary.date
                      AND f.phase IS NOT daily_summary.travel_phase)
    """).rowcount


def _anomaly(conn, ctx: dict) -> dict:
    """How surprising the day was against recent days of its phase (0 to 1), once the routine model is live."""
    if get_value("LOC_ROUTINE_MODE", "shadow") != "live":
        return {"anomaly_score": None}
    row = conn.execute("""
        SELECT surprise FROM ml_predictions WHERE model = 'loc_routine' AND key = 'day' AND ts_key = ?
    """, (ctx["date"],)).fetchone()
    return {"anomaly_score": row["surprise"] if row else None}


def sync_anomaly_score(conn) -> int:
    """Fill older days once the routine model is live: a day is scored when its data is complete, which can be late."""
    if get_value("LOC_ROUTINE_MODE", "shadow") != "live":
        return 0
    found = """(SELECT surprise FROM ml_predictions p
                WHERE p.model = 'loc_routine' AND p.key = 'day' AND p.ts_key = daily_summary.date)"""
    return conn.execute(f"""
        UPDATE daily_summary SET anomaly_score = {found}
        WHERE {found} IS NOT NULL AND {found} IS NOT anomaly_score
    """).rowcount


def _novelty(conn, ctx: dict) -> dict:
    """The share of the day's ground that was new, from the movement novelty model once it is live."""
    if get_value("LOC_NOVELTY_MODE", "shadow") != "live":
        return {"novelty_score": None}
    row = conn.execute("""
        SELECT value FROM ml_predictions
        WHERE model = 'loc_novelty' AND source = 'model' AND key = 'new' AND ts_key = ?
    """, (ctx["date"],)).fetchone()
    return {"novelty_score": row["value"] if row else None}


def _dominant_place(conn, ctx: dict) -> dict:
    """
    Most-visited place for the day. Returns country/region/city metadata
    with `city` sourced from the pre-computed `locality` column, falling
    back to the raw `city` field for places geocoded before the migration.
    Also returns the dominant known_place_id based on the longest overlapping
    place_visit within the day's UTC window.
    """
    row = conn.execute("""
        SELECT place_id, COUNT(*) AS c
        FROM location_unified_clean
        WHERE timestamp >= ? AND timestamp < ?
          AND place_id IS NOT NULL
        GROUP BY place_id
        ORDER BY c DESC LIMIT 1
    """, (ctx["utc_start"], ctx["utc_end"])).fetchone()

    if not row:
        return {
            "country_code": None, "country": None, "region": None,
            "city": None, "dominant_place_id": None,
            "dominant_known_place_id": None,
        }

    place_id = row["place_id"]
    place = conn.execute("""
        SELECT country_code, country, region, locality, city
        FROM places WHERE id = ?
    """, (place_id,)).fetchone()

    if not place:
        return {
            "country_code": None, "country": None, "region": None,
            "city": None, "dominant_place_id": place_id,
            "dominant_known_place_id": None,
        }

    known = conn.execute("""
        SELECT
            pv.known_place_id,
            SUM(
                CAST(
                    (strftime('%s', MIN(COALESCE(pv.departed_at, ?), ?)) -
                     strftime('%s', MAX(pv.arrived_at, ?)))
                AS REAL) / 60.0
            ) AS overlap_mins
        FROM place_visits_cleaned pv
        WHERE pv.arrived_at < ?
          AND (pv.departed_at IS NULL OR pv.departed_at > ?)
        GROUP BY pv.known_place_id
        ORDER BY overlap_mins DESC
        LIMIT 1
    """, (
        ctx["utc_end"], ctx["utc_end"],   # COALESCE fallback, MIN cap
        ctx["utc_start"],                  # MAX floor
        ctx["utc_end"],                    # arrived before day end
        ctx["utc_start"],                  # departed after day start
    )).fetchone()

    best_city = place["locality"] or place["city"]
    return {
        "country_code":            place["country_code"],
        "country":                 place["country"],
        "region":                  place["region"],
        "city":                    best_city,
        "dominant_place_id":       place_id,
        "dominant_known_place_id": known["known_place_id"] if known else None,
    }

def _movement(conn, ctx: dict) -> dict:
    loc = conn.execute("""
        SELECT COUNT(*) AS n FROM location_unified
        WHERE timestamp >= ? AND timestamp < ?
    """, (ctx["utc_start"], ctx["utc_end"])).fetchone()

    ovl = conn.execute("""
        SELECT COUNT(*) AS n FROM location_overland_cleaned
        WHERE timestamp >= ? AND timestamp < ?
    """, (ctx["utc_start"], ctx["utc_end"])).fetchone()

    distinct = conn.execute("""
        SELECT COUNT(DISTINCT place_id) AS n FROM location_unified_clean
        WHERE timestamp >= ? AND timestamp < ?
          AND place_id IS NOT NULL
    """, (ctx["utc_start"], ctx["utc_end"])).fetchone()

    flights = conn.execute("""
        SELECT COUNT(*) AS n FROM flights
        WHERE (departed_at >= ? AND departed_at < ?)
           OR (arrived_at  >= ? AND arrived_at  < ?)
    """, (ctx["utc_start"], ctx["utc_end"],
          ctx["utc_start"], ctx["utc_end"])).fetchone()

    # Coverage: cleaned overland points during waking hours vs expected
    waking_start = _shift_utc(ctx["utc_start"], hours=6)
    ovl_waking = conn.execute("""
        SELECT COUNT(*) AS n FROM location_overland_cleaned
        WHERE timestamp >= ? AND timestamp < ?
    """, (waking_start, ctx["utc_end"])).fetchone()

    # The day's period sets the expected rate (capture mode); full mode is the EXPECTED_POINTS_PER_HOUR setting.
    expected = WAKING_HOURS * capture_policy_for(ctx.get("date"), conn).overland_points_per_hour
    coverage = round(min(100.0, ovl_waking["n"] / expected * 100), 2) \
        if expected else None
    
    new_places = conn.execute("""
        SELECT COUNT(*) AS n FROM known_places 
        WHERE first_seen >= ? AND first_seen < ? AND deleted_at IS NULL
    """, (ctx["utc_start"], ctx["utc_end"])).fetchone()

    return {
        "location_points":       loc["n"],
        "overland_points":       ovl["n"],
        "overland_coverage_pct": coverage,
        "distinct_places":       distinct["n"],
        "new_places_visited":    new_places["n"],
        "was_in_transit":        1 if flights["n"] > 0 else 0,
    }


def _movement_entropy(conn, ctx: dict) -> dict:
    """
    Shannon entropy of GPS point distribution across distinct place_ids.
    Higher entropy = more dispersed movement; lower = concentrated at one place.
    Returns None if fewer than 10 points exist (insufficient data).
    """
    import math
    rows = conn.execute("""
        SELECT place_id, COUNT(*) AS n
        FROM location_overland_cleaned
        WHERE timestamp >= ? AND timestamp < ?
          AND place_id IS NOT NULL
        GROUP BY place_id
    """, (ctx["utc_start"], ctx["utc_end"])).fetchall()

    counts = [r["n"] for r in rows]
    total = sum(counts)
    if total < 10:
        return {"movement_entropy": None}

    entropy = -sum((c / total) * math.log2(c / total) for c in counts if c > 0)
    return {"movement_entropy": round(entropy, 4)}


def _settling_day(conn, ctx: dict) -> dict:
    """
    Days since the first location_complete=1 day on or after the most recent
    country entry. Day 1 = that first complete day. NULL if no transition exists.

    Counts from the first day with real GPS coverage rather than from
    entered_at directly, so border crossings where early GPS data is sparse
    (Overland not yet configured, first day in-transit, etc.) don't produce
    an inflated settling_day on subsequent days.
    """
    row = conn.execute("""
        SELECT entered_at FROM country_transitions
        WHERE entered_at <= ?
        ORDER BY entered_at DESC LIMIT 1
    """, (ctx["utc_end"],)).fetchone()

    if not row:
        return {"settling_day": None}

    entered_date_str = row["entered_at"][:10]

    # Find the first day in daily_summary with real location data on or after entry
    anchor = conn.execute("""
        SELECT MIN(date) AS first_complete
        FROM daily_summary
        WHERE date >= ? AND location_complete = 1
    """, (entered_date_str,)).fetchone()

    if not anchor or not anchor["first_complete"]:
        return {"settling_day": None}

    anchor_date  = datetime.strptime(anchor["first_complete"], "%Y-%m-%d").date()
    current_date = datetime.strptime(ctx["date"], "%Y-%m-%d").date()
    return {"settling_day": (current_date - anchor_date).days + 1}


def _shift_utc(utc_ts: str, hours: int) -> str:
    dt = datetime.fromisoformat(utc_ts.replace("Z", "+00:00"))
    return (dt + timedelta(hours=hours)).strftime("%Y-%m-%dT%H:%M:%SZ")


# ---------------------------------------------------------------------------
# Domain spec
# ---------------------------------------------------------------------------

LOCATION_DOMAIN = Domain(
    name="location",
    columns=frozenset({
        "country_code", "country", "region", "city", "dominant_place_id",
        "dominant_known_place_id", "location_points", "overland_points",
        "overland_coverage_pct", "distinct_places", "new_places_visited",
        "was_in_transit",
        "movement_entropy", "settling_day", "novelty_score", "travel_phase", "anomaly_score",
    }),
    completeness_flag="location_complete",
    compute_fn=compute_location_data,
    # Location is near-realtime — 1 day of buffer is plenty for any
    # straggler Shortcuts uploads.
    completeness_predicate=closed_after(1),
)


@flow(
    name="Compute Daily Summary — Location",
    on_failure=[notify_on_completion], on_crashed=[notify_on_completion], on_completion=[log_on_success]
)
def compute_location_flow(local_date: str) -> dict:
    logger = get_run_logger()
    data = LOCATION_DOMAIN.upsert_for_date(local_date)
    logger.info(f"{local_date}: location domain upserted "
                f"(country={data.get('country')}, city={data.get('city')}, "
                f"points={data.get('location_points')})")
    result = {"local_date": local_date, **data}
    record_flow_result(result)
    return result