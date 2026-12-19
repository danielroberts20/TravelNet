import logging

from config import general
from triggers.dispatch import dispatch
from util import haversine_m
from config.general import (
    LOCATION_CHANGE_RADIUS_M,
    LOCATION_MINIMUM_POINTS,
    LOCATION_STATIONARITY_RADIUS_M,
    LOCATION_STAY_DURATION_MINS,
    LOCATION_REVISIT_DURATION_MINS,
    LOCATION_DEPARTURE_CONFIRMATION_MINS,
    LOCATION_STREAK_POINT_LIMIT,
    LOCATION_MANUAL_ADD_MAX_POINT_AGE_MINS,
    LOCATION_AIRBORNE_ALTITUDE_M,
)
from database.location.geocoding import get_place_id, insert_geocode, reverse_geocode
from database.location.known_places.table import table as known_places_table, KnownPlaceRecord
from database.connection import get_conn, to_iso_str
from database.location.sub_places.attribution import attribute_visit
from datetime import datetime, timedelta, timezone

logger = logging.getLogger(__name__)


def label_place(place_id: int, label: str) -> bool:
    return known_places_table.label_place(place_id, label)


# ---------------------------------------------------------------------------
# Streak detection (Fix 1)
# ---------------------------------------------------------------------------

def get_stationary_streak(limit: int = None):
    """Return the current stationary streak of GPS points, or None.

    Queries the most recent `limit` points from location_unified_clean ordered by
    timestamp DESC, anchors on the most recent point, and walks backward
    accumulating points that fall within LOCATION_STATIONARITY_RADIUS_M of
    that anchor.  Stops at the first point outside the radius.

    Returns (centroid_lat, centroid_lon, streak_start, streak_end, point_count)
    where streak_start / streak_end are ISO timestamp strings, or None if
    there are fewer than LOCATION_MINIMUM_POINTS in the streak.

    Duration must be checked by the caller against the appropriate threshold:
      - known place arrival : LOCATION_REVISIT_DURATION_MINS
      - new place discovery : LOCATION_STAY_DURATION_MINS
    """
    if limit is None:
        limit = LOCATION_STREAK_POINT_LIMIT

    with get_conn(read_only=True) as conn:
        points = conn.execute("""
            SELECT timestamp, latitude, longitude
            FROM location_unified_clean
            ORDER BY timestamp DESC
            LIMIT ?
        """, (limit,)).fetchall()

    if not points:
        return None

    anchor_lat = points[0]['latitude']
    anchor_lon = points[0]['longitude']

    streak = []
    for p in points:
        if haversine_m(anchor_lat, anchor_lon, p['latitude'], p['longitude']) <= LOCATION_STATIONARITY_RADIUS_M:
            streak.append(p)
        else:
            break  # first point outside radius ends the contiguous streak

    if len(streak) < LOCATION_MINIMUM_POINTS:
        return None

    # streak is in DESC order; oldest is last
    streak_end   = streak[0]['timestamp']   # most recent
    streak_start = streak[-1]['timestamp']  # oldest

    avg_lat = sum(p['latitude']  for p in streak) / len(streak)
    avg_lon = sum(p['longitude'] for p in streak) / len(streak)

    return avg_lat, avg_lon, streak_start, streak_end, len(streak)


def streak_is_airborne(streak_start: str, streak_end: str) -> bool:
    """Return True if a stationary streak is really an in-flight frozen position.

    In flight the phone has no GPS fix, so the Shortcuts location action keeps
    reporting the last one: identical lat/lon/altitude every 5 minutes, which
    looks exactly like a long stay. The tell is altitude. Real places in the
    data never exceed ~410 m, flights cruise at 9-13 km, so the default
    LOCATION_AIRBORNE_ALTITUDE_M (6000 m) separates them cleanly.

    A streak is airborne when at least half of its altitude-bearing points
    (either source) are above the threshold. Streaks with no altitude data are
    never treated as airborne — we only suppress on positive evidence.
    """
    with get_conn(read_only=True) as conn:
        row = conn.execute("""
            SELECT COUNT(*) AS n,
                   COALESCE(SUM(altitude > ?), 0) AS high
            FROM location_unified_clean
            WHERE timestamp BETWEEN ? AND ? AND altitude IS NOT NULL
        """, (LOCATION_AIRBORNE_ALTITUDE_M, streak_start, streak_end)).fetchone()
    return row['n'] > 0 and row['high'] * 2 >= row['n']


def _streak_duration_mins(streak_start: str, streak_end: str) -> float:
    """Return the duration of a streak in minutes using point timestamps."""
    start_dt = datetime.fromisoformat(streak_start)
    end_dt   = datetime.fromisoformat(streak_end)
    return (end_dt - start_dt).total_seconds() / 60


# ---------------------------------------------------------------------------
# Departure detection (Fix 2 + 3)
# ---------------------------------------------------------------------------

def get_all_open_visits():
    """Return all place_visits rows where departed_at IS NULL, joined to known_places."""
    with get_conn(read_only=True) as conn:
        return conn.execute("""
            SELECT pv.id, pv.known_place_id, kp.latitude, kp.longitude, pv.arrived_at, kp.radius_m
            FROM place_visits pv
            JOIN known_places kp ON kp.id = pv.known_place_id
            WHERE pv.departed_at IS NULL
              AND pv.superseded_by IS NULL      -- a merged place's open visit lives on in its parent
              AND kp.deleted_at IS NULL
            ORDER BY pv.arrived_at DESC
        """).fetchall()


def get_first_point_after(timestamp: str):
    """Return the first location_unified row with timestamp strictly after the given value.

    Reads the raw view on purpose: a point flagged as noise still shows the phone was tracking, which is all
    this check needs. Every other query here reads location_unified_clean."""
    with get_conn(read_only=True) as conn:
        return conn.execute("""
            SELECT timestamp FROM location_unified
            WHERE timestamp > ?
            ORDER BY timestamp ASC
            LIMIT 1
        """, (timestamp,)).fetchone()


def effective_radius_m(radius_m) -> float:
    """A place's own radius, or the global LOCATION_CHANGE_RADIUS_M when it has none."""
    return radius_m if radius_m else LOCATION_CHANGE_RADIUS_M


def get_last_in_radius_timestamp(kp_lat: float, kp_lon: float, arrived_at: str, radius_m=None):
    """Find the timestamp marking the end of the *current* stay at a known place.

    Walks forward chronologically from arrived_at, tracking the most recent
    in-radius point seen so far. Whenever an out-of-radius point is found, the
    absence is only treated as a genuine departure if it persists for at least
    LOCATION_DEPARTURE_CONFIRMATION_MINS — either because a subsequent in-radius
    return happens only after that many minutes have elapsed, or because no
    in-radius return ever follows. If the device comes back within radius
    before the confirmation window elapses, that gap is a blip (not a real
    departure): scanning resumes from the return point instead of stopping.

    This prevents a later, unrelated revisit to the same known place from being
    folded into the current stay — the function stops at the first confirmed
    departure and never scans past it looking for later data.
    """
    radius = effective_radius_m(radius_m)
    with get_conn(read_only=True) as conn:
        rows = conn.execute("""
            SELECT timestamp, latitude, longitude FROM location_unified_clean
            WHERE timestamp >= ?
            ORDER BY timestamp ASC
        """, (arrived_at,)).fetchall()

    last_in_radius = None
    n = len(rows)
    i = 0
    while i < n:
        r = rows[i]
        if haversine_m(kp_lat, kp_lon, r['latitude'], r['longitude']) <= radius:
            last_in_radius = r['timestamp']
            i += 1
            continue

        # Out-of-radius point — determine whether the absence is confirmed.
        gap_start_dt = datetime.fromisoformat(r['timestamp'])
        confirmed = True
        j = i + 1
        while j < n:
            rj = rows[j]
            elapsed_mins = (datetime.fromisoformat(rj['timestamp']) - gap_start_dt).total_seconds() / 60
            if haversine_m(kp_lat, kp_lon, rj['latitude'], rj['longitude']) <= radius:
                if elapsed_mins < LOCATION_DEPARTURE_CONFIRMATION_MINS:
                    confirmed = False  # returned before the gap was confirmed — just a blip
                break
            if elapsed_mins >= LOCATION_DEPARTURE_CONFIRMATION_MINS:
                break  # absence persisted long enough to confirm, regardless of what follows
            j += 1

        if confirmed:
            return last_in_radius

        # Blip, not a departure — resume scanning from the in-radius return point.
        i = j

    return last_in_radius


def check_departure():
    """Check all open visits for departure and close any that are confirmed.

    Departure is confirmed when:
      1. The last in-radius point is older than LOCATION_DEPARTURE_CONFIRMATION_MINS.
      2. At least one location point exists after that last in-radius point,
         confirming that tracking continued and the absence is real departure,
         not a tracking gap.

    departed_at is set to the last in-radius timestamp — the accurate moment
    the place was last visited, not the moment of detection.
    """
    open_visits = get_all_open_visits()
    if not open_visits:
        return

    confirmation_cutoff = to_iso_str(
        datetime.now(timezone.utc) - timedelta(minutes=LOCATION_DEPARTURE_CONFIRMATION_MINS)
    )

    for visit in open_visits:
        visit_id, place_id, kp_lat, kp_lon, arrived_at, radius_m = visit

        last_in = get_last_in_radius_timestamp(kp_lat, kp_lon, arrived_at, radius_m)

        if last_in is None:
            # No in-radius point found since arrived_at — stale/orphaned visit.
            # Use arrived_at itself as a safe fallback so we still close it.
            last_in = arrived_at

        if last_in >= confirmation_cutoff:
            continue  # still within the confirmation window

        if get_first_point_after(last_in) is None:
            continue  # no data after last_in — can't distinguish departure from tracking gap

        # Confirmed departure
        arrived_dt  = datetime.fromisoformat(arrived_at)
        departed_dt = datetime.fromisoformat(last_in)
        duration_mins = max(0, int((departed_dt - arrived_dt).total_seconds() / 60))

        known_places_table.close_visit(visit_id, place_id, last_in, duration_mins)

        # Sub-place attribution must never break departure handling.
        try:
            attribute_visit(visit_id)
        except Exception:
            logger.exception("Sub-place attribution failed for visit %d", visit_id)

        with get_conn(read_only=True) as conn:
            row = conn.execute(
                "SELECT label FROM known_places WHERE id = ?", (place_id,)
            ).fetchone()
        name = row['label'] if row['label'] else f"known place {place_id}"
        logger.important("Departed %s after %d mins", name, duration_mins)


# ---------------------------------------------------------------------------
# Idempotency helper (used by retroactive scanner)
# ---------------------------------------------------------------------------

def visit_exists(place_id: int, arrived_at: str, departed_at: str = None) -> bool:
    """Return True if an existing visit's time range overlaps the candidate's.

    The candidate range is [arrived_at, departed_at or now) — departed_at is
    None for the retroactive scanner's use case (checking a not-yet-opened
    visit against history), which means "still open, extends to now."
    Existing visits with departed_at IS NULL are treated the same way.

    Used by the retroactive scanner to avoid creating duplicate/overlapping
    visit records when the same historical window is processed more than once.
    """
    now_str = to_iso_str(datetime.now(timezone.utc))
    candidate_end = departed_at or now_str
    with get_conn(read_only=True) as conn:
        row = conn.execute("""
            SELECT id FROM place_visits
            WHERE known_place_id = ?
              AND arrived_at < ?
              AND COALESCE(departed_at, ?) > ?
        """, (place_id, candidate_end, now_str, arrived_at)).fetchone()
    return row is not None


# ---------------------------------------------------------------------------
# Arrival helpers
# ---------------------------------------------------------------------------

def get_address(lat, lon):
    lat_r = round(lat, 3)
    lon_r = round(lon, 3)
    with get_conn(read_only=True) as conn:
        row = conn.execute("""
        SELECT * FROM places
        WHERE lat_snap = ? AND lon_snap = ?
        """, (lat_r, lon_r)).fetchone()
    return dict(row) if row else None

def get_nearest_known_place(lat, lon):
    """Return the nearest known place whose own radius contains the point, else None.

    A place's radius is known_places.radius_m, or LOCATION_CHANGE_RADIUS_M when it has none.
    """
    with get_conn(read_only=True) as conn:
        rows = conn.execute(
            "SELECT id, latitude, longitude, radius_m FROM known_places WHERE deleted_at IS NULL"
        ).fetchall()
    closest = None
    closest_dist = float('inf')
    for r in rows:
        dist = haversine_m(lat, lon, r['latitude'], r['longitude'])
        if dist <= effective_radius_m(r['radius_m']) and dist < closest_dist:
            closest = r
            closest_dist = dist
    return closest


def _handle_known_place(nearest, arrived_at: str) -> bool:
    """Record a visit (or note an ongoing one) for a known place.

    Returns True if a new visit was opened, False if a visit is already active.
    """
    place_id = nearest['id']
    with get_conn(read_only=True) as conn:
        row = conn.execute(
            "SELECT current_visit_id, label FROM known_places WHERE id = ?",
            (place_id,),
        ).fetchone()

    name = row['label'] if row['label'] else f"known place {place_id}"

    if row['current_visit_id'] is not None:
        with get_conn(read_only=True) as conn:
            valid_visit = conn.execute(
                "SELECT id FROM place_visits WHERE id = ? AND known_place_id = ? AND departed_at IS NULL",
                (row['current_visit_id'], place_id),
            ).fetchone()
        if valid_visit is not None:
            logger.info("Still at %s, no action needed", name)
            return False
        # Stale current_visit_id (wrong place or already closed) — clear it.
        with get_conn() as conn:
            conn.execute("UPDATE known_places SET current_visit_id = NULL WHERE id = ?", (place_id,))

    visit_id = known_places_table.insert_visit(place_id, arrived_at)

    if visit_id is None:
        # Lost the race: another call opened a visit for this place between our
        # SELECT above and this INSERT. The unique index is the source of truth —
        # repair current_visit_id to point at the visit that actually won.
        with get_conn(read_only=True) as conn:
            open_visit = conn.execute(
                "SELECT id FROM place_visits WHERE known_place_id = ? AND departed_at IS NULL",
                (place_id,),
            ).fetchone()
        if open_visit is not None:
            known_places_table.set_current_visit(place_id, open_visit['id'])
        logger.info("Still at %s, no action needed (open visit already exists)", name)
        return False

    logger.important("Return visit to %s", name)
    known_places_table.increment_visit_count(place_id, arrived_at, visit_id)
    return True


def auto_radius_m(lat: float, lon: float, start: str, end: str) -> int | None:
    """Size a new place from its discovery stay: twice the 95th-percentile distance of the
    stay's points from the centre, clamped to LOCATION_AUTO_RADIUS_MIN_M..MAX_M.
    None when there are too few points to judge."""
    with get_conn(read_only=True) as conn:
        rows = conn.execute("""
            SELECT latitude, longitude FROM location_unified_clean
            WHERE timestamp BETWEEN ? AND ?
        """, (start, end)).fetchall()
    if len(rows) < LOCATION_MINIMUM_POINTS:
        return None
    dists = sorted(haversine_m(lat, lon, r['latitude'], r['longitude']) for r in rows)
    p95 = dists[int(0.95 * (len(dists) - 1))]
    return int(round(min(max(2 * p95, general.LOCATION_AUTO_RADIUS_MIN_M), general.LOCATION_AUTO_RADIUS_MAX_M)))


def _handle_new_place(lat: float, lon: float, arrived_at: str, streak_end: str | None = None) -> None:
    """Create a new known place and its first visit, then fire the discovery notification.

    With LOCATION_AUTO_RADIUS_MODE 'live' the place gets its own radius sized from the
    discovery stay; in 'shadow' the size is only logged and the place uses the global radius.
    """
    radius_m = None
    mode = general.LOCATION_AUTO_RADIUS_MODE
    if mode in ("shadow", "live"):
        end = streak_end or to_iso_str(datetime.fromisoformat(arrived_at) + timedelta(minutes=LOCATION_STAY_DURATION_MINS))
        try:
            sized = auto_radius_m(lat, lon, arrived_at, end)
        except Exception:
            logger.exception("Auto radius failed at %.4f, %.4f", lat, lon)
            sized = None
        if mode == "live":
            radius_m = sized
        else:
            logger.info("[shadow] auto radius for new place at %.4f, %.4f would be %s m", lat, lon, sized)
    geo_place_id = get_place_id(lat, lon)
    place_id = known_places_table.insert(KnownPlaceRecord(
        latitude=lat, longitude=lon, first_seen=arrived_at, place_id=geo_place_id, radius_m=radius_m,
    ))
    visit_id = known_places_table.insert_visit(place_id, arrived_at)
    known_places_table.set_current_visit(place_id, visit_id)

    logger.important("New location detected at %.5f, %.5f", lat, lon)

    # The spot may not be geocoded yet (get_address -> None); fall back to coordinates
    # rather than leaving `body` unbound after the place and visit are already written.
    address = get_address(lat, lon)
    locality = address.get("locality", None) if address else None
    body = f"Discovered {f'in {locality}' if locality else f'near {lat:.3f}, {lon:.3f}'}. Tap here to add a label"
    
    now = to_iso_str(datetime.now(timezone.utc))

    dispatch(trigger="location_change",
             payload={"lat": lat, "lon": lon, "first_seen": now},
             cooldown_hours=1,
             noti_title="📍 New Location Discovered",
             noti_body=body)


# ---------------------------------------------------------------------------
# Manual add (bypasses the stay-duration threshold)
# ---------------------------------------------------------------------------

class ManualAddError(Exception):
    """The current location cannot be added as a known place."""


class NoRecentLocationError(ManualAddError):
    """No GPS point recent enough to represent the current location."""


class AirborneError(ManualAddError):
    """The current location looks like an in-flight frozen position."""


class AlreadyKnownPlaceError(ManualAddError):
    """The current location is already inside an existing known place."""

    def __init__(self, place_id: int, label: str | None):
        super().__init__(f"Already within known place {place_id}")
        self.place_id = place_id
        self.label = label


def add_known_place_now(label: str | None = None, notes: str | None = None) -> int:
    """Immediately promote the current location to a known place.

    Skips LOCATION_STAY_DURATION_MINS and LOCATION_MINIMUM_POINTS. Uses the
    stationary-streak centroid and start when a streak exists, otherwise the
    single most recent GPS point. Opens a visit so departure detection and
    later return-visit handling work exactly as for auto-discovered places.
    No discovery notification is sent — the user initiated this.

    Raises NoRecentLocationError if the newest point is missing/stale, and
    AlreadyKnownPlaceError if it falls within LOCATION_CHANGE_RADIUS_M of an
    existing known place. Returns the new known_places id.
    """
    with get_conn(read_only=True) as conn:
        latest = conn.execute("""
            SELECT timestamp, latitude, longitude
            FROM location_unified_clean
            ORDER BY timestamp DESC
            LIMIT 1
        """).fetchone()

    if latest is None:
        raise NoRecentLocationError("No location data available")

    age_mins = (datetime.now(timezone.utc) - datetime.fromisoformat(latest['timestamp'])).total_seconds() / 60
    if age_mins > LOCATION_MANUAL_ADD_MAX_POINT_AGE_MINS:
        raise NoRecentLocationError(
            f"Latest location point is {age_mins:.0f} min old (max {LOCATION_MANUAL_ADD_MAX_POINT_AGE_MINS})"
        )

    streak = get_stationary_streak()
    if streak is not None:
        lat, lon, arrived_at, _, _ = streak
    else:
        lat, lon, arrived_at = latest['latitude'], latest['longitude'], latest['timestamp']

    if streak_is_airborne(arrived_at, latest['timestamp']):
        raise AirborneError("Current location looks like an in-flight position (altitude too high)")

    nearest = get_nearest_known_place(lat, lon)
    if nearest is not None:
        with get_conn(read_only=True) as conn:
            existing = conn.execute(
                "SELECT label FROM known_places WHERE id = ?", (nearest['id'],)
            ).fetchone()
        raise AlreadyKnownPlaceError(nearest['id'], existing['label'] if existing else None)

    place_id = known_places_table.insert(KnownPlaceRecord(
        latitude=lat, longitude=lon, first_seen=arrived_at,
        place_id=get_place_id(lat, lon),
        label=label or None, notes=notes or None,
    ))
    visit_id = known_places_table.insert_visit(place_id, arrived_at)
    known_places_table.set_current_visit(place_id, visit_id)
    logger.important("Manually added known place %d at %.5f, %.5f", place_id, lat, lon)
    return place_id


def add_known_place_at(lat: float, lon: float, label: str | None = None, notes: str | None = None,
                       radius_m: int | None = None, force: bool = False) -> int:
    """Add a known place at given coordinates (the Dashboard map's "Add place here").

    Unlike add_known_place_now no visit is opened: the owner is pointing at a map,
    not standing there. Raises AlreadyKnownPlaceError when the point is inside
    another place's radius, unless ``force``. Returns the new known_places id.
    """
    if not force:
        nearest = get_nearest_known_place(lat, lon)
        if nearest is not None:
            with get_conn(read_only=True) as conn:
                existing = conn.execute("SELECT label FROM known_places WHERE id = ?", (nearest['id'],)).fetchone()
            raise AlreadyKnownPlaceError(nearest['id'], existing['label'] if existing else None)
    now = to_iso_str(datetime.now(timezone.utc))
    with get_conn() as conn:
        place_id = conn.execute("""
            INSERT INTO known_places (latitude, longitude, place_id, first_seen, visit_count, label, notes, radius_m)
            VALUES (?, ?, ?, ?, 0, ?, ?, ?)
        """, (lat, lon, get_place_id(lat, lon), now, label or None, notes or None, radius_m)).lastrowid
    logger.important("Added known place %d from the map", place_id)
    return place_id


# ---------------------------------------------------------------------------
# Core detection logic (shared by real-time trigger and retroactive scan)
# ---------------------------------------------------------------------------

def detect_arrival(streak=None):
    """Run arrival detection against the current stationary streak.

    Accepts a pre-computed streak tuple so the retroactive scanner can pass
    in a streak built from a historical point window without re-querying.
    If streak is None the live streak is computed from the DB.

    Returns True if a visit was opened (new or revisit), False otherwise.
    """
    if streak is None:
        streak = get_stationary_streak()
    if streak is None:
        return False

    lat, lon, streak_start, streak_end, point_count = streak
    duration = _streak_duration_mins(streak_start, streak_end)

    if streak_is_airborne(streak_start, streak_end):
        logger.info("Ignoring stationary streak at %.4f, %.4f (%d pts): airborne", lat, lon, point_count)
        return False

    nearest = get_nearest_known_place(lat, lon)

    if nearest is not None:
        # Known place — short arrival window
        if duration >= LOCATION_REVISIT_DURATION_MINS:
            # The streak (150 m, latest points) can start before a departure that check_departure
            # just recorded (radius/gap jitter). Re-opening then duplicated the stay every run.
            if visit_exists(nearest['id'], streak_start):
                logger.info("Streak at known place %d starts inside an existing visit — not reopening", nearest['id'])
                return False
            _handle_known_place(nearest, streak_start)
            return True
    else:
        # Unknown place — long arrival window
        if duration >= LOCATION_STAY_DURATION_MINS:
            _handle_new_place(lat, lon, streak_start, streak_end)
            return True

    return False


# ---------------------------------------------------------------------------
# Real-time trigger entry point
# ---------------------------------------------------------------------------

def run():
    check_departure()
    detect_arrival()
