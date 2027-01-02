"""
config/general.py
~~~~~~~~~~~~~~~~~
Static paths, constants, and editable runtime configuration for TravelNet.

All values that should be tunable at runtime are registered with the
@editable() decorator so they appear in the /metadata/config endpoint and can
be overridden via config_overrides.json without a code change.

Directory constants are created on module import (mkdir exist_ok=True) so
the application never starts with a missing backup directory.
"""
from datetime import datetime
from pathlib import Path
from config.editable import editable
from yarl import URL # type: ignore


# ---------------------------------------------------------------------------
# Storage & Backups
# ---------------------------------------------------------------------------

DATA_DIR = Path("/data") # Path("/hdd")
#SSD_DIR = Path("/ssd")

DB_FILE = DATA_DIR / "travel.db" # SSD_DIR / "travel.db"

DATA_BACKUP_DIR = DATA_DIR / "backups"
DATABASE_BACKUP_DIR = DATA_BACKUP_DIR / "db"

# Written by the host health monitor (scripts/check_system_health.py, root cron every 15 min);
# the host directory is mounted read-only into the container (docker-compose.yml).
HOST_REPORT_FILE = Path("/host-health/host_report.json")
HOST_REPORT_STALE_SECONDS = 45 * 60   # three missed cron runs
READINESS_MIN_FREE_MB = 500
UPLOADS_BACKUP_DIR = DATA_BACKUP_DIR / "uploads"
FX_BACKUP_DIR = UPLOADS_BACKUP_DIR / "fx"
HEALTH_BACKUP_DIR = UPLOADS_BACKUP_DIR / "health"
WORKOUT_BACKUP_DIR = HEALTH_BACKUP_DIR / "workouts"
MOOD_BACKUP_DIR = HEALTH_BACKUP_DIR / "mood"
LOCATION_BACKUP_DIR = UPLOADS_BACKUP_DIR / "location"
LOCATION_SHORTCUTS_BACKUP_DIR = LOCATION_BACKUP_DIR / "shortcuts"
LOCATION_OVERLAND_BACKUP_DIR = LOCATION_BACKUP_DIR / "overland"
REVOLUT_BACKUP_DIR = UPLOADS_BACKUP_DIR / "revolut"
WISE_BACKUP_DIR = UPLOADS_BACKUP_DIR / "wise"
COMMBANK_BACKUP_DIR = UPLOADS_BACKUP_DIR / "commbank"
JOURNAL_BACKUP_DIR = UPLOADS_BACKUP_DIR / "journal"
JOURNAL_DIR = DATA_DIR / "journal"

# Stored photos (compressed copies + thumbnails). In production this is a bind mount of a folder on the HDD
# (see docker-compose.yml); if the mount is missing the upload endpoint refuses to write rather than silently
# filling the SSD.
PHOTOS_DIR = DATA_DIR / "photos"
PHOTOS_REQUIRE_MOUNT = True
PHOTO_MAX_EDGE = 1600            # px, longest side of the stored copy
PHOTO_THUMB_EDGE = 400
PHOTO_JPEG_QUALITY = 70
PHOTO_MAX_UPLOAD_BYTES = 40 * 1024 * 1024

BACKUP_DIRS = [
    DATA_BACKUP_DIR,
    DATABASE_BACKUP_DIR,
    UPLOADS_BACKUP_DIR,
    FX_BACKUP_DIR,
    HEALTH_BACKUP_DIR,
    WORKOUT_BACKUP_DIR,
    MOOD_BACKUP_DIR,
    LOCATION_BACKUP_DIR,
    LOCATION_SHORTCUTS_BACKUP_DIR,
    LOCATION_OVERLAND_BACKUP_DIR,
    REVOLUT_BACKUP_DIR,
    WISE_BACKUP_DIR,
    COMMBANK_BACKUP_DIR,
    JOURNAL_BACKUP_DIR,
]

# DATA_DIR is a Docker volume mount — only create subdirs when running inside Docker.
# Outside Docker (e.g. during tests), /data won't exist and we skip the mkdir calls
# to avoid creating stray directories relative to the process working directory.
if DATA_DIR.exists():
    for backup_dir in BACKUP_DIRS:
        backup_dir.mkdir(parents=True, exist_ok=True)
    JOURNAL_DIR.mkdir(parents=True, exist_ok=True)

STALE_DAYS = editable("STALE_DAYS", "Number of days to consider a backup stale", group="Storage & Backups")(7)
STALE_DAYS_REMOTE = editable("STALE_DAYS_REMOTE", "Days before the weekly off-site (R2) backup counts as stale (a week plus a day for the run itself)", group="Storage & Backups")(8)
STALE_DAYS_REVOLUT = editable("STALE_DAYS_REVOLUT", "Days before the Revolut upload backup counts as stale (manual monthly export, so just over a month)", group="Storage & Backups")(35)
STALE_DAYS_WISE = editable("STALE_DAYS_WISE", "Days before the Wise upload backup counts as stale (manual monthly export, so just over a month)", group="Storage & Backups")(35)
STALE_DAYS_COMMBANK = editable("STALE_DAYS_COMMBANK", "Days before the CommBank upload backup counts as stale (manual monthly export, so just over a month)", group="Storage & Backups")(35)
STALE_DAYS_FX = editable("STALE_DAYS_FX", "Days before FX rates count as stale. The daily flow fetches today minus 2 days, so the newest date is naturally up to ~3.6 days old", group="Storage & Backups")(4)
PAGE_SIZE = editable("PAGE_SIZE", "Number of records to fetch at a time", group="Storage & Backups")(2000)


# ---------------------------------------------------------------------------
# Notifications
# ---------------------------------------------------------------------------
SLEEP_REMINDER_LOOKBACK_DAYS = editable("SLEEP_REMINDER_LOOKBACK_DAYS", "Number of past nights used to predict tonight's sleep onset time. Higher values smooth out unusual nights but are slower to adapt after a major timezone change.", group="Notifications")(14)
SLEEP_REMINDER_LEAD_MINUTES = editable("SLEEP_REMINDER_LEAD_MINUTES", "How many minutes before your predicted sleep onset to send the reminder. 30 minutes gives time to wind down and get the watch on.", group="Notifications")(30)
SLEEP_REMINDER_FALLBACK_TIME = editable("Sleep Reminder: Fallback Time (HH:MM)", "Reminder time used when fewer than SLEEP_REMINDER_MIN_DATA_NIGHTS nights of sleep data are available (e.g. first days after arrival). 24h format.", group="Notifications")("22:30")
SLEEP_REMINDER_MIN_DATA_NIGHTS = editable("Sleep Reminder: Minimum Data Nights", "Minimum number of sleep onset records required before the model is used. Below this threshold the fallback time is used instead.", group="Notifications")(3)

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

LOG_DIR = Path("./logs/")
LOG_DIR.mkdir(exist_ok=True)
LOG_FILE = LOG_DIR / "server.log"
WARN_FILE = LOG_DIR / "server.warn.log"
ERROR_FILE = LOG_DIR / "server.error.log"

DAILY_CRON_JOBS = [
    "geocode_places",
    "get_fx",
    "backfill_place",
    #"detect_timezone_transitions",
    #"detect_country_transitions",
    "push_public_stats",
    #"compute_daily_summary",
]


# ---------------------------------------------------------------------------
# Runtime Configuration
# ---------------------------------------------------------------------------

OVERRIDES_PATH = DATA_DIR / "config_overrides.json"

TRAVEL_YML = Path("/travel.yml")


# ---------------------------------------------------------------------------
# Flight Detection
# ---------------------------------------------------------------------------
FLIGHT_SPEED_MIN_KMH = editable("FLIGHT_SPEED_MIN_KMH", description="A move at least this fast (km/h) is asked about in the Review queue as a possible flight.", group="Flight Detection")(250)
FLIGHT_DISTANCE_MIN_KM = editable("FLIGHT_DISTANCE_MIN_KM", description="Minimum great-circle distance (km) across a gap to be considered a possible flight.", group="Flight Detection")(200)


# ---------------------------------------------------------------------------
# API & Access Control
# ---------------------------------------------------------------------------

PUBLIC_ALLOWED_PREFIXES: list[str] = ["/public/"]
# What api.travelnet.dev (the internet) may reach: exact paths only, one trailing slash tolerated. The Shortcuts' and
# Health Auto Export's upload routes, Overland, the Watchdog heartbeat and the status routes (docs
# plans/NARROW_TOKENS.md, phase 6). Everything else, the Dashboard's routes included, is reachable only on the LAN and
# the tailnet. This replaced the old "/upload/" prefix rule on 2026-12-13.
API_ALLOWED_PATHS: list[str] = [
    "/upload/shortcut", "/upload/location/shortcut", "/upload/location/overland", "/upload/location/discard",
    "/upload/health/data", "/upload/health/mood", "/upload/health/workout",
    "/upload/transaction/cash", "/upload/transaction/commbank", "/upload/transaction/revolut", "/upload/transaction/wise",
    "/upload/journal/quick", "/upload/journal/export",
    "/upload/photos", "/upload/photos/file", "/upload/photos/cursor",
    "/upload/watchdog/heartbeat", "/metadata/status", "/metadata/deployment_tz",
    "/v1/spend-notes",    # the iOS Shortcut: what was bought (per-token scope spend-notes:write; spend_notes/router.py)
    "/v1/device-events",   # the iOS/watch app (per-device tokens; device_events/router.py)
    "/v1/webhooks/endute",  # Endute webhooks (HMAC-signed; banking/webhook_router.py; 404 until ENDUTE_WEBHOOK_SECRET is set)
]


# ---------------------------------------------------------------------------
# Travel Itinerary
# ---------------------------------------------------------------------------

COUNTRY_DEPARTURE_DATES = editable("COUNTRY_DEPARTURE_DATES", "Dates", group="Travel Itinerary")({
    "UK": (datetime(year=2026, month=6, day=11)),
    "USA": datetime(year=2026, month=9, day=2)
})

# TRAVEL_START_DATE and TRAVEL_START_DATE_TIMESTAMP are not stored here: they are read through the
# periods accessor (database/periods/accessor.py), which returns the start of the current travel period.
# COUNTRY_DEPARTURE_DATES["UK"] stays the editable source of the first trip's start until the travel.yml
# split (see plans/LONG_TERM_AUDIT.md); the accessor's sync keeps the seeded period equal to it.
# Consumed by data-filter logic (journal days, photo cursor, pruning guard). Tests may still patch them.
def __getattr__(name):
    if name in ("TRAVEL_START_DATE", "TRAVEL_START_DATE_TIMESTAMP"):
        from database.periods.accessor import travel_start_datetime  # lazy: database.* imports this module
        start = travel_start_datetime()
        if start is None:
            raise AttributeError(f"{name}: no travel period and COUNTRY_DEPARTURE_DATES has no 'UK' date")
        return start if name == "TRAVEL_START_DATE" else int(start.timestamp())
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def _refresh_derived():
    """Called by load_overrides() after patching editables. Keeps the Travel period's start equal to the
    COUNTRY_DEPARTURE_DATES setting. Best effort: the table may not exist yet on a first start."""
    try:
        from database.periods.accessor import sync_travel_start_from_settings
        sync_travel_start_from_settings()
    except Exception as e:  # noqa: BLE001 - never block startup on a derived value
        print(f"[config] Could not sync the Travel period start: {e}")


# ---------------------------------------------------------------------------
# Location models (ml/). Changing a stop or gap setting needs a backfill of ml-location-daily.
# ---------------------------------------------------------------------------

LOC_STAY_MIN_MINS = editable("LOC_STAY_MIN_MINS", "Minutes spent in one spot that count as a stop", group="Location models")(5)
LOC_STAY_RADIUS_M = editable("LOC_STAY_RADIUS_M", "Distance in meters from where a stop began that still counts as the same spot", group="Location models")(75)
LOC_GAP_COVERED_HOURS = editable("LOC_GAP_COVERED_HOURS", "Longest GPS silence, ending where it began, that still counts as recorded time (the phone was still)", group="Location models")(12)
LOC_TRAIN_TIMEOUT_MINUTES = editable("LOC_TRAIN_TIMEOUT_MINUTES", "Most minutes one location model may train on the GPU PC before it is stopped", group="Location models")(30)
LOC_NOVELTY_MODE = editable("LOC_NOVELTY_MODE", "Movement novelty model: off, shadow (runs, but nothing reads it) or live (fills the daily summary's novelty score)", group="Location models")("shadow")
LOC_ROUTINE_MODE = editable("LOC_ROUTINE_MODE", "Routine and surprise model: off, shadow (predicts, scores and raises review cards, but the daily summary stays empty) or live (fills the daily summary's anomaly score)", group="Location models")("shadow")
LOC_SURPRISE_TOP_SHARE = editable("LOC_SURPRISE_TOP_SHARE", "Share of the most surprising days that raise a review card (0.05 is the top 5%)", group="Location models")(0.05)
LOC_SURPRISE_CARDS_PER_WEEK = editable("LOC_SURPRISE_CARDS_PER_WEEK", "Most unusual-day review cards raised in a week (0 raises none)", group="Location models")(2)
LOC_PLACE_CLUSTERS_MODE = editable("LOC_PLACE_CLUSTERS_MODE", "Place clusters model: off, shadow (groups stops and raises review cards, but nothing else reads the groups) or live", group="Location models")("shadow")
LOC_CLUSTER_CARDS_PER_WEEK = editable("LOC_CLUSTER_CARDS_PER_WEEK", "Most place cluster review cards raised in a week (0 raises none)", group="Location models")(3)
LOC_PLACE_TYPES_MODE = editable("LOC_PLACE_TYPES_MODE", "Place types model: off, shadow (guesses what each place is and raises review cards, but nothing else reads the guesses) or live", group="Location models")("shadow")
LOC_PLACE_TYPE_CARDS_PER_WEEK = editable("LOC_PLACE_TYPE_CARDS_PER_WEEK", "Most place type review cards raised in a week (0 raises none)", group="Location models")(5)
LOC_PLACE_TYPE_CARDS_AT_FIRST = editable("LOC_PLACE_TYPE_CARDS_AT_FIRST", "Most place type cards in a week until 30 places are answered", group="Location models")(10)
LOC_GPS_CLEAN_MODE = editable("LOC_GPS_CLEAN_MODE", "GPS cleaning model (still or moving, spikes): off or live (writes the cleaned track the Location map and journal day map draw, and its daily scores). When off, new points are drawn as recorded", group="Location models")("live")
LOC_TRANSPORT_MODE = editable("LOC_TRANSPORT_MODE", "Transport mode model: off, shadow (guesses how each journey was travelled and is scored, but journeys keep the speed rules' guess) or live", group="Location models")("shadow")
LOC_PHASE_MODE = editable("LOC_PHASE_MODE", "Trip phase rule: off, shadow (marks days and raises review cards, but the daily summary stays empty) or live (fills the daily summary's travel phase)", group="Location models")("shadow")
LOC_PHASES_MODE = editable("LOC_PHASES_MODE", "Learned trip phase model: off, shadow (finds types of day, asks you to name them and is compared with the rule) or live (also writes its stretches beside the rule's)", group="Location models")("shadow")
LOC_SETTLING_MODE = editable("LOC_SETTLING_MODE", "Settling in and jet lag model: off, shadow (curves after each move on its Dashboard card, nothing else reads them) or live", group="Location models")("shadow")
LOC_DESTINATIONS_MODE = editable("LOC_DESTINATIONS_MODE", "Destination profiles model: off, shadow (profiles each leg for its Dashboard card, nothing else reads them as settled) or live", group="Location models")("shadow")
LOC_EMBEDDINGS_MODE = editable("LOC_EMBEDDINGS_MODE", "Day types model: off, shadow (groups days and finds similar ones for its Dashboard card, nothing else reads them) or live", group="Location models")("shadow")
LOC_PHASE_CARDS_PER_WEEK = editable("LOC_PHASE_CARDS_PER_WEEK", "Most trip phase review cards raised in a week", group="Location models")(3)
LOC_PURPOSE_CARDS_PER_WEEK = editable("LOC_PURPOSE_CARDS_PER_WEEK", "Most working or exploring review cards raised in a week (0 raises none)", group="Location models")(2)
LOC_JOURNEY_CARDS_PER_WEEK = editable("LOC_JOURNEY_CARDS_PER_WEEK", "Most journey review cards raised in a week (0 raises none). The first run raises one larger batch from the last 30 days", group="Location models")(5)
LOC_JOURNEY_WALK_KPH = editable("LOC_JOURNEY_WALK_KPH", "Journey speed rule: walking up to this fast (90th percentile, km/h)", group="Location models")(7.5)
LOC_JOURNEY_RUN_KPH = editable("LOC_JOURNEY_RUN_KPH", "Journey speed rule: running up to this fast (km/h)", group="Location models")(15.0)
LOC_JOURNEY_CYCLE_KPH = editable("LOC_JOURNEY_CYCLE_KPH", "Journey speed rule: cycling up to this fast (km/h)", group="Location models")(30.0)
LOC_JOURNEY_ROAD_KPH = editable("LOC_JOURNEY_ROAD_KPH", "Journey speed rule: road or rail up to this fast, unknown above it (km/h)", group="Location models")(250.0)


# ---------------------------------------------------------------------------
# Location
# ---------------------------------------------------------------------------

LOCATION_CHANGE_RADIUS_M = editable("LOCATION_CHANGE_RADIUS_M", "Distance in meters to consider a location change", group="Location")(500)
LOCATION_STAY_DURATION_MINS = editable("LOCATION_STAY_DURATION_MINS", "Duration in minutes of stationary GPS required to confirm a new (previously unseen) location", group="Location")(30)
LOCATION_REVISIT_DURATION_MINS = editable("LOCATION_REVISIT_DURATION_MINS", "Duration in minutes of stationary GPS required to confirm a return visit to a known location (shorter than LOCATION_STAY_DURATION_MINS)", group="Location")(5)
LOCATION_DEPARTURE_CONFIRMATION_MINS = editable("LOCATION_DEPARTURE_CONFIRMATION_MINS", "Minutes since the last in-radius point required to confirm a departure (applies to all place types). 10 since 2026-12: at 5, walks inside a place split visits", group="Location")(10)
LOCATION_AUTO_RADIUS_MODE = editable("LOCATION_AUTO_RADIUS_MODE", "Size a newly discovered place's radius from its first stay: off, shadow (log only) or live", group="Location")("shadow")
LOCATION_AUTO_RADIUS_MIN_M = editable("LOCATION_AUTO_RADIUS_MIN_M", "Smallest radius in meters the auto-size may give a new place", group="Location")(250)
LOCATION_AUTO_RADIUS_MAX_M = editable("LOCATION_AUTO_RADIUS_MAX_M", "Largest radius in meters the auto-size may give a new place", group="Location")(500)
LOCATION_MERGE_STITCH_GAP_MINS = editable("LOCATION_MERGE_STITCH_GAP_MINS", "When places are merged, visits of the merged places this close together (minutes) become one visit of the new place", group="Location")(30)
SUB_PLACE_ATTRIBUTION_MODE = editable("SUB_PLACE_ATTRIBUTION_MODE", "Attribute sub-places to a visit from GPS when the visit closes: off, shadow (log only) or live", group="Location")("shadow")
SUB_PLACE_MIN_DWELL_MINS = editable("SUB_PLACE_MIN_DWELL_MINS", "Minutes inside a sub-place radius needed to count it as visited", group="Location")(5)
SUB_PLACE_EXIT_TOLERANCE_MINS = editable("SUB_PLACE_EXIT_TOLERANCE_MINS", "Minutes outside a sub-place radius tolerated before a sub-place stretch ends", group="Location")(3)
SUB_PLACE_RESCAN_MODE = editable("SUB_PLACE_RESCAN_MODE", "Nightly rescan of which sub-places each visit touched: off, shadow (report only) or live", group="Location")("shadow")
SUB_PLACE_SUGGESTIONS = editable("SUB_PLACE_SUGGESTIONS", "Review queue suggestions about sub-places and places: on or off", group="Location")("on")
SUB_PLACE_SPOT_MIN_VISITS = editable("SUB_PLACE_SPOT_MIN_VISITS", "Visits that must include a stop at a spot before it is suggested as a sub-place", group="Location")(2)
SUB_PLACE_SPOT_MIN_MINS = editable("SUB_PLACE_SPOT_MIN_MINS", "Total minutes at a spot before it is suggested as a sub-place", group="Location")(30)
SUB_PLACE_FIT_MIN_VISITS = editable("SUB_PLACE_FIT_MIN_VISITS", "Extra visits a wider circle must pick up before widening is suggested", group="Location")(3)
PLACE_OVERLAP_MIN_MOVES = editable("PLACE_OVERLAP_MIN_MOVES", "Moves between two overlapping places before merging them is suggested", group="Location")(3)
SUB_PLACE_MIN_CONFIDENCE = editable("SUB_PLACE_MIN_CONFIDENCE", "Confidence (0 to 1) a sub-place stay needs to be recorded; below it the visit stays on the parent place", group="Location")(0.6)
SUB_PLACE_MAX_ACCURACY_M = editable("SUB_PLACE_MAX_ACCURACY_M", "The nightly sub-place rescan ignores GPS points less accurate than this (meters)", group="Location")(50)
LOCATION_MINIMUM_POINTS = editable("LOCATION_MINIMUM_POINTS", "Minimum number of location points within the stay duration to consider it a valid stay", group="Location")(5)
LOCATION_STATIONARITY_RADIUS_M = editable("LOCATION_STATIONARITY_RADIUS_M", "Distance in meters that location points must be within to be considered stationary rather than in transit", group="Location")(150)
LOCATION_STREAK_POINT_LIMIT = editable("LOCATION_STREAK_POINT_LIMIT", "Maximum number of recent location points to scan when computing the current stationary streak", group="Location")(1000)
LOCATION_AIRBORNE_ALTITUDE_M = editable("LOCATION_AIRBORNE_ALTITUDE_M", "Altitude in meters above which a stationary GPS streak is treated as an in-flight frozen position (phone has no fix, Shortcuts repeats the last one) and is never turned into a known place or visit", group="Location")(6000)
LOCATION_MANUAL_ADD_MAX_POINT_AGE_MINS = editable("LOCATION_MANUAL_ADD_MAX_POINT_AGE_MINS", "Maximum age in minutes of the latest GPS point for the dashboard 'Add current location' button to accept it as the current location", group="Location")(30)
LOCATION_NOISE_ACCURACY_THRESHOLD = editable("LOCATION_NOISE_ACCURACY_THRESHOLD", "Threshold for horizontal accuracy to consider a location point as tier 1 noise", group="Location")(100)
TIER2_TRAILING_SKIP = editable("TIER2_TRAILING_SKIP", "Number of most recent points to skip when applying tier 2 noise flags, due to incomplete next-point context", group="Location")(10)
TIER2_DISPLACEMENT_M = editable("TIER2_DISPLACEMENT_M", "Distance in meters that a point must displace from its predecessor to be considered a potential noise spike in tier 2 detection", group="Location")(150)
TIER2_RETURN_M = editable("TIER2_RETURN_M", "Distance in meters that the point following a potential tier 2 spike must return to be considered an out-and-back noise signature", group="Location")(150)
TIER2_WINDOW_S = editable("TIER2_WINDOW_S", "Time window in seconds to look for the next point when applying tier 2 noise flags", group="Location")(30)
TIER3_MODE = editable("TIER3_MODE", "Tier 3 (Kalman gate) GPS noise: off, shadow (write the smoothed track, only count what would be flagged) or live (also write tier-3 noise flags)", group="Location")("shadow")
TIER3_CHI2 = editable("TIER3_CHI2", "Tier 3: a fix is an outlier only if its normalised innovation squared (2 degrees of freedom) is above this; 25 is about 1 in 270,000 for a clean fix", group="Location")(25.0)
TIER3_MIN_DEVIATION_M = editable("TIER3_MIN_DEVIATION_M", "Tier 3: and only if it is also at least this many metres from where the filter expected it", group="Location")(40.0)
TIER3_GAP_S = editable("TIER3_GAP_S", "Tier 3: a silence longer than this many seconds starts a new filter run", group="Location")(300)
TIER3_RESET_AFTER = editable("TIER3_RESET_AFTER", "Tier 3: after this many rejections in a row the device is taken to have really moved (phone off, flight) and the filter restarts", group="Location")(5)
TIER3_REPROCESS_HOURS = editable("TIER3_REPROCESS_HOURS", "Tier 3: the nightly flow rebuilds tier-3 flags and the smoothed track for this many recent hours", group="Location")(48)

LOCATION_TIME_WINDOW = editable(
    "LOCATION_TIME_WINDOW",
    "Seconds — match window between Overland and Shortcuts points when deduplicating",
    group="Location"
)(60)

LOCATION_DIST_THRESHOLD = editable(
    "LOCATION_DIST_THRESHOLD",
    "Degrees — distance below which two points are considered the same location (~1 km)",
    group="Location"
)(0.01)

GAP_ANNOTATION_TOLERANCE_MINUTES = editable(
    "GAP_ANNOTATION_TOLERANCE_MINUTES",
    "Tolerance in minutes applied on each side of an annotation when checking\n"
    "whether it covers a detected data gap.  A value of 10 means an annotation\n"
    "needs to start at most 10 min before the gap and end at most 10 min after it.",
    group="Location"
)(10)

DWELL_MIN_POINTS = editable(key="DWELL_MIN_POINTS",
                            description="Minimum consecutive GPS points in a new country before registering a country transition. " \
                                        "Higher values filter out more border noise.", group="Location")(3)

PUBLIC_LOCATION_CELL_KM = editable(
    "PUBLIC_LOCATION_CELL_KM",
    "Edge length in km of the grid cells used by the unauthenticated /public/location endpoint. A real "
    "position is snapped to the centre of its cell, so every request for the same area returns the same "
    "point and averaging many requests cannot recover anything finer than a cell.",
    group="Location"
)(10.0)

PUBLIC_LOCATION_FUZZ_RADIUS_KM = editable(
    "PUBLIC_LOCATION_FUZZ_RADIUS_KM",
    "Max radius in km of the fixed offset added to a grid cell's centre by /public/location. The offset is "
    "derived from a keyed hash of the cell, so it is the same on every call (never re-rolled).",
    group="Location"
)(2.5)

PUBLIC_LOCATION_DELAY_HOURS = editable(
    "PUBLIC_LOCATION_DELAY_HOURS",
    "/public/location only uses positions at least this many hours old, so the endpoint cannot be used to "
    "watch the current location in real time.",
    group="Location"
)(6)

PUBLIC_LOCATION_HISTORY_MAX_DAYS = editable(
    "PUBLIC_LOCATION_HISTORY_MAX_DAYS",
    "Longest window, in days, that /public/location?since= will return. Older `since` values are clamped.",
    group="Location"
)(31)

PUBLIC_EXPLORER_PUSH = editable(
    "PUBLIC_EXPLORER_PUSH",
    "Publish the public website's Explorer file. Off (shadow): build-public-explorer builds and checks the file and "
    "writes it to the data folder only. On: it also commits it to the public repo, where GitHub Pages serves it.",
    group="Location"
)(False)


# ---------------------------------------------------------------------------
# Weather
# ---------------------------------------------------------------------------

OPEN_METEO_URL = (URL("https://archive-api.open-meteo.com/v1/archive"))
OPEN_METEO_FORECAST_URL = (URL("https://historical-forecast-api.open-meteo.com/v1/forecast"))
HOURLY_VARS = editable("HOURLY_VARS", "OpenMeteo API variables that are per hour", group="Weather")([
    "temperature_2m",
    "apparent_temperature",
    "relative_humidity_2m",
    "dewpoint_2m",
    "precipitation",
    "windspeed_10m",
    "winddirection_10m",
    "windgusts_10m",
    "weathercode",
    "cloudcover",
    "surface_pressure",
    "shortwave_radiation",
    "is_day",
])

DAILY_VARS = editable("DAILY_VARS", "OpenMeteo API variables that are per day", group="Weather")([
    "sunrise",
    "sunset",
    "temperature_2m_max",
    "temperature_2m_min",
    "precipitation_sum",
    "precipitation_hours",
    "snowfall_sum",
    "wind_speed_10m_max",
    "wind_gusts_10m_max",
    "daylight_duration",
    "sunshine_duration",
])

# Coordinate rounding resolution — matches Open-Meteo's ~10 km grid
COORD_PRECISION = editable("COORD_PRECISION", "Number of decimal places to round lat/lon coordinates for OpenMeteo requests", group="Weather")(1)

WEATHER_MAX_RPS = editable("WEATHER_MAX_RPS", "Maximum Open-Meteo requests per second (heavy load ceiling)", group="Weather")(5.0)

WEATHER_WORKERS = editable("WEATHER_WORKERS", "Number of concurrent worker threads for weather fetching", group="Weather")(5)

WEATHER_FETCH_TIMEOUT: int = 10  # seconds per request; replaces the old 30 s timeout

WEATHER_LOOKBACK_DAYS = editable("Weather: Lookback Days", "Number of days of weather data to fetch per run.", group="Weather")(14)


WEATHER_LAG_DAYS = editable("Weather: Lag Days", "How many days behind today to end the fetch window. Open-Meteo's archive endpoint requires at least 1-2 days lag.", group="Weather")(3)

# ---------------------------------------------------------------------------
# Foreign Exchange / Financial
# ---------------------------------------------------------------------------

COL_CITY_RADIUS_KM = editable("COL_CITY_RADIUS_KM", "Radius from the centre of a city to consider when matching for cost of living", group="Financial")(50)
TRANSACTION_COL_BATCH_SIZE = editable("TRANSACTION_COL_BATCH_SIZE", "Batch size for computing cost of living for transactions when inserting them in to the daily summaries", group="Financial")(500)
FX_TIMEFRAME_URL = URL("https://api.exchangerate.host/timeframe")
FX_DATE_URL      = URL("https://api.exchangerate.host/historical")
SELF_NAMES = editable("SELF_NAMES", "Names that may appear on transactions as you. NOT case sensitive", group="Financial")([
    "dan roberts",
    "daniel roberts",
    "daniel james roberts",
    "daniel james rober",       # NatWest cuts names at 18 characters
    "d roberts",
    "roberts d",
    "d j roberts",
    "dj roberts",
    "dan james roberts",
    "roberts d j",
    "roberts dj"
])
OWN_TRANSFER_PATTERNS = editable("OWN_TRANSFER_PATTERNS", "Descriptions that mean money moved between your own accounts, so it is neither spending nor income. Regular expressions, NOT case sensitive", group="Financial")([
    r"^revolut account revolut\b",             # NatWest -> Revolut
    r"^wise account \S+ dr via mobile\b",     # NatWest -> Wise
    r"^savings$",                              # NatWest -> savings
    r"^from a/c \d+ savings\b",                # NatWest savings -> NatWest
    r"\bissued by revolut\*",                 # a Wise card topping up Revolut
    r"^(apple|google) pay top-up by \*",       # the Revolut side of that
    r"^balance migration to another region",   # Revolut moving a balance between its own companies
    r"^topped up account$",                    # money added to Wise
    r"^trading 212 uk\b",                      # money back from Trading 212
])
UNNAMED_TRANSFER_PATTERNS = editable("UNNAMED_TRANSFER_PATTERNS", "Transfers whose description does not say who was paid. One is only treated as your own when the same amount arrives in another of your accounts within 3 days. Regular expressions, NOT case sensitive", group="Financial")([
    r"^transfer to other bank\b",              # CommBank
])
CURRENCIES = editable("CURRENCIES", "Currencies used on travel", group="Financial")(["GBP", "USD", "CAD", "EUR", "AUD", "NZD", "FJD", "THB", "KHR", "VND", "LAK"])
SOURCE_CURRENCY = editable("SOURCE_CURRENCY", "Currency to convert from", group="Financial")("GBP")

# Bank APIs (banking/, the sync-bank-accounts flow)
BANK_SYNC_OVERLAP_DAYS = editable("BANK_SYNC_OVERLAP_DAYS", "Bank APIs: days before the last synced date that each sync fetches again, to catch transactions the bank booked late", group="Financial")(7)
BANK_SETTLE_LAG_DAYS = editable("BANK_SETTLE_LAG_DAYS", "Bank APIs: days after the provider last received data before a date counts as fully synced (late bookings)", group="Financial")(3)
BANK_SHADOW_BACKFILL_DAYS = editable("BANK_SHADOW_BACKFILL_DAYS", "Bank APIs: how far back a shadow account's first sync reaches when it has no start date", group="Financial")(90)
BANK_DIVERT_MANUAL = editable("BANK_DIVERT_MANUAL", "Bank APIs: keep manual Revolut and Wise rows that a live API account now owns in transactions_manual (for the reconciliation) instead of dropping them", group="Financial")(False)
RECONCILE_WINDOW_DAYS = editable("RECONCILE_WINDOW_DAYS", "Bank APIs: how many days back the daily reconcile compares API rows with manual uploads (it stops at the newest manual row)", group="Financial")(120)
REVIEW_ALERT_GBP = editable("REVIEW_ALERT_GBP", "Review queue: a new finance item with at least this much money at stake (GBP) gets an immediate push when the reconcile run raises it, instead of waiting for the daily digest; 0 turns the immediate push off", group="Financial")(50.0)
CATEGORISER_MODE = editable("CATEGORISER_MODE", "Spend categorisation: off (merchant memory then OpenAI), shadow (the same, and also record what the local memory and model would have said) or live (the local steps answer first and only the rest go to OpenAI)", group="Finance")("shadow")

CATEGORY_REVIEW_BELOW = editable("CATEGORY_REVIEW_BELOW", "A transaction categorised with less than this confidence (0 to 1) is sent to Review; 0 turns this off", group="Finance")(0.8)

TRANSACTION_CATEGORIES = editable("TRANSACTION_CATEGORIES", "Distinct categories to classify transactions using LLM-based classification", group="Financial")({
    "Housing": "Long-stay rent where the owner lives, home repairs, furnishings and home insurance. Nights booked while travelling belong in Travel & Leisure.",
    "Utilities": "Recurring bills for electricity, gas, water, heating, internet, and mobile phone services.",
    "Groceries": "Food, beverages, and household essentials purchased at supermarkets or grocery stores.",
    "Transportation": "Fuel, public transit, intercity buses and trains, ride-shares (Uber/Lyft), parking, tolls, and vehicle maintenance.",
    "Healthcare": "Medical services, doctor visits, dental, pharmacy purchases, and health insurance premiums.",
    "Food & Dining": "Meals and drinks consumed at restaurants, cafes, bars, nightclubs, fast food outlets, and delivery (Deliveroo/UberEats).",
    "Entertainment": "Digital subscriptions and app charges (streaming, cloud storage, Apple/Google), cinema, concerts, gaming, hobbies and ticketed events.",
    "Shopping": "Non-essential retail purchases including clothing, electronics, home decor, and general e-commerce.",
    "Travel & Leisure": "Flights, hotels, hostels, holiday rentals, car hire, visas and entry fees, travel insurance, and vacation-specific activities.",
    "Income": "Incoming funds from salary, wages, bonuses, interest, dividends, or tax refunds.",
    "Savings & Investments": "Contributions to savings accounts, ISAs, pension funds, or stock market investments.",
    "Debt Repayment": "Payments toward credit card balances, personal loans, student loans, or other borrowed capital.",
    "Transfers": "Internal movement of money between your own accounts (e.g., from Checking to Savings).",
    "Education": "Tuition fees, professional courses, textbooks, and school-related expenses.",
    "Personal Care": "Self-care expenses including laundry, gym and fitness costs, hair salons, spas, toiletries and cosmetics.",
    "Gifts & Donations": "Charitable contributions and purchases intended as gifts for others.",
    "Friends & Family": "Casual transfers to/from individuals via apps like Venmo, PayPal, or Revolut for shared costs, splitting bills, or social reimbursements.",
    "Cash Withdrawal": "ATM or cashpoint withdrawals",
    "Fees & Charges": "Non-discretionary financial costs imposed by banks or service providers, including account fees, foreign exchange (FX) fees, ATM fees, overdraft charges, and late payment penalties. These are costs of using financial services rather than purchases of goods or services.",
    "Miscellaneous": "Fallback category for transactions that cannot be confidently classified due to missing, unclear, or ambiguous information. Prefer this over guessing when classification confidence is low."
})
TRANSACTION_SUBCATEGORIES = {
    "Housing": [
        "Rent",
        "Home Insurance",
        "Maintenance & Repairs",
        "Furnishings"
    ],
    "Utilities": [
        "Electricity",
        "Gas",
        "Water",
        "Internet",
        "Mobile Phone"
    ],
    "Groceries": [
        "Supermarket",
        "Convenience Store",
        "Alcohol & Tobacco"
    ],
    "Transportation": [
        "Public Transport",
        "Intercity Bus & Train",
        "Fuel",
        "Ride-share",
        "Parking",
        "Tolls",
        "Vehicle Maintenance"
    ],
    "Healthcare": [
        "Doctor / GP",
        "Dental",
        "Pharmacy",
        "Health Insurance"
    ],
    "Food & Dining": [
        "Restaurant",
        "Cafe",
        "Fast Food",
        "Delivery",
        "Bar / Pub"
    ],
    "Entertainment": [
        "Subscriptions & Apps",
        "Gaming",
        "Events & Tickets",
        "Hobbies"
    ],
    "Shopping": [
        "Clothing",
        "Electronics",
        "Home Goods",
        "General Retail"
    ],
    "Travel & Leisure": [
        "Flights",
        "Accommodation",
        "Activities & Tours",
        "Travel Insurance",
        "Car Hire",
        "Visas & Entry Fees"
    ],
    "Income": [
        "Salary",
        "Bonus",
        "Interest",
        "Refund",
        "Other Income"
    ],
    "Savings & Investments": [
        "Savings Transfer",
        "Pension Contribution",
        "Investments"
    ],
    "Debt Repayment": [
        "Credit Card Payment",
        "Loan Repayment",
        "Student Loan Repayment"
    ],
    "Transfers": [
        "Internal Transfer",
        "Currency Conversion"
    ],
    "Education": [
        "Tuition",
        "Courses",
        "Books",
        "Learning Subscriptions"
    ],
    "Personal Care": [
        "Haircut",
        "Skincare & Cosmetics",
        "Toiletries",
        "Laundry",
        "Fitness"
    ],
    "Gifts & Donations": [
        "Gifts",
        "Charity"
    ],
    "Friends & Family": [
        "Reimbursement Given",
        "Reimbursement Received"
    ],
    "Cash Withdrawal": [
        "ATM Withdrawal",
        "Cashback"
    ],
    "Fees & Charges": [
        "Bank Fees",
        "ATM Fees",
        "FX Fees",
        "Late Fees"
    ],
    "Miscellaneous": [
        "Uncategorised"
    ]
}


# ---------------------------------------------------------------------------
# Health
# ---------------------------------------------------------------------------

HEALTH_STALE_ALERT_FILE = DATA_DIR / "health_stale_alert.json"

THRESHOLD_HR_BPM = editable("THRESHOLD_HR_BPM", "Lactate threshold heart rate in BPM for TSS calculation", group="Health")(170)

INTERVAL_MINUTES = editable("INTERVAL_MINUTES", "Number of minutes between Shortcut location entries.\nAlso used for health metric aggregation", group="Health")(5)

HEALTH_GAP_LOOKBACK_DAYS = editable("HEALTH_GAP_LOOKBACK_DAYS", "Days of history to analyse for gap detection", group="Health")(7)

HEALTH_GAP_MIN_NIGHTS = editable("HEALTH_GAP_MIN_NIGHTS", "Consecutive missing sleep nights needed to count as a sleep gap", group="Health")(2)

HEALTH_MIN_POINTS_AFTER = editable("HEALTH_MIN_POINTS_AFTER", "Records that must follow a closed gap before it is confirmed (otherwise it stays 'open')", group="Health")(5)

HEALTH_GAP_ESCALATE_DAYS = editable("HEALTH_GAP_ESCALATE_DAYS", "Days an open gap may stay unconfirmed before it is escalated to confirmed", group="Health")(3)

HEALTH_GAP_EXPORT_VERIFY_DELAY_HOURS = editable("HEALTH_GAP_EXPORT_VERIFY_DELAY_HOURS", "Hours after a manual-export check-off before the gap is re-verified", group="Health")(1)

HEALTH_GAP_EXPORT_PAD_HOURS = editable("HEALTH_GAP_EXPORT_PAD_HOURS", "Padding (hours) either side of a gap in the suggested HAE export range", group="Health")(2)

HEALTH_GAP_PULL_PAD_HOURS = editable("HEALTH_GAP_PULL_PAD_HOURS", "Padding (hours) either side of a gap when pulling it from the phone. Generous on purpose: re-pulled rows replace the stored ones, so extra padding only costs bandwidth", group="Health")(12)

HEALTH_GAP_RECOVERY_COOLDOWN_HOURS = editable("HEALTH_GAP_RECOVERY_COOLDOWN_HOURS", "Minimum hours between recovery notifications for the same unrecovered gap. Keep below 24 so the daily check's schedule jitter never skips a day", group="Health")(20)

HEALTH_GAP_RECOVERY_WAIT_MINUTES = editable("HEALTH_GAP_RECOVERY_WAIT_MINUTES", "Minutes to wait for the HAE server to come up after sending the recovery notification", group="Health")(30)

HEALTH_GAP_RECOVERY_MAX_REQUESTS = editable("HEALTH_GAP_RECOVERY_MAX_REQUESTS", "Maximum HAE requests per recovery session (whole gaps only, ~0.8s each). 0 = unlimited. Keeps a session short enough for the phone to stay unlocked", group="Health")(600)

HEALTH_GAP_DIGEST_WEEKDAY = editable("HEALTH_GAP_DIGEST_WEEKDAY", "Weekday (0=Mon) on which digest-only gaps are emailed", group="Health")(0)

HEALTH_UPLOAD_STALE_HOURS = editable("HEALTH_UPLOAD_STALE_HOURS", "Number of hours after which a health upload is considered stale", group="Health")(10)

# ---------------------------------------------------------------------------
# Journal
# ---------------------------------------------------------------------------

JOURNAL_SCHEDULE_HOUR = editable("JOURNAL_SCHEDULE_HOUR", "Local hour at which the journal reminder planner runs each day (baked into its cron). It picks a quiet moment later that day, so it must run before your usual first quiet hour.", group="Journal")(9)
JOURNAL_BACKLOG_AFTER_DAYS = editable("JOURNAL_BACKLOG_AFTER_DAYS", "After this many consecutive uncovered days, stop the daily quick-entry nudge and switch to one weekly full-length catch-up nudge.", group="Journal")(3)
JOURNAL_BACKLOG_INTERVAL_DAYS = editable("JOURNAL_BACKLOG_INTERVAL_DAYS", "Minimum days between weekly backlog nudges.", group="Journal")(7)
JOURNAL_RETRO_COUNT_DAYS = editable("JOURNAL_RETRO_COUNT_DAYS", "The default for how recently a single-day retro entry must be written to count as 'journalled' for reminders: within this many days of the day it covers (a period can set its own limit, `periods.journal_retro_days`). Multi-day entries always count for every day they cover.", group="Journal")(3)
JOURNAL_ACTIVITY_WEEKS = editable("JOURNAL_ACTIVITY_WEEKS", "Weeks of step and location history used to learn when you are typically quiet. Recent weeks weigh more.", group="Journal")(6)
JOURNAL_WAKE_BUFFER_MINUTES = editable("JOURNAL_WAKE_BUFFER_MINUTES", "Never nudge until you have typically been awake this long.", group="Journal")(120)
JOURNAL_SLEEP_BUFFER_MINUTES = editable("JOURNAL_SLEEP_BUFFER_MINUTES", "Never nudge within this many minutes of your typical sleep onset.", group="Journal")(90)
JOURNAL_FALLBACK_HOUR = editable("JOURNAL_FALLBACK_HOUR", "Hour (0-23) preferred when there is no activity data to learn from (cold start, and the tie-breaker).", group="Journal")(20)
JOURNAL_LEARN_MIN_ENTRIES = editable("JOURNAL_LEARN_MIN_ENTRIES", "Contemporaneous entries needed before the hours you actually write at are blended into the timing model.", group="Journal")(8)

# ---------------------------------------------------------------------------
# Daily Summary
# ---------------------------------------------------------------------------

RECOMPUTE_WINDOW_DAYS = editable("RECOMPUTE_WINDOW_DAYS", "How many past days to scan for rows needing recompute", group="Daily Summary")(14)
WAKING_HOURS = editable("WAKING_HOURS", "Typical hours you are awake and active. 18 would be 06:00 local → local midnight", group="Daily Summary")(18)
EXPECTED_POINTS_PER_HOUR = editable("EXPECTED_POINTS_PER_HOUR", "Expected Overland points at typical cadence during waking hours.", group="Daily Summary")(60)
BACKFILL_MONTHS = editable("BACKFILL_MONTHS", "Number of months to backfill for transaction data", group="Daily Summary")(2)
BACKFILL_DAYS = editable("BACKFILL_DAYS", "Number of days to backfill for weather data. Must exceed the 40-day weather fetch window", group="Daily Summary")(45)

# ---------------------------------------------------------------------------
# Machine Learning: feature correlations (flow compute-feature-correlations)
# ---------------------------------------------------------------------------

ML_CORR_MIN_PAIRS = editable("ML_CORR_MIN_PAIRS", "Minimum number of days two features must share before their correlation is computed. Fewer shows as 'not enough data'.", group="Machine Learning")(30)
ML_CORR_FDR_Q = editable("ML_CORR_FDR_Q", "False-discovery rate (Benjamini-Hochberg q) below which a correlation counts as significant.", group="Machine Learning")(0.05)
ML_CORR_BASELINE_DAYS = editable("ML_CORR_BASELINE_DAYS", "Width in days of the centred rolling median that the day-to-day view compares each value with. Use an odd number.", group="Machine Learning")(29)
ML_CORR_BASELINE_MIN_DAYS = editable("ML_CORR_BASELINE_MIN_DAYS", "Minimum valid days inside the baseline window before a day gets a day-to-day value.", group="Machine Learning")(10)
ML_CORR_EXCLUDE_TRANSIT = editable("ML_CORR_EXCLUDE_TRANSIT", "Leave transit (flight) days out of the correlations. They are outliers: little walking and broken sleep.", group="Machine Learning")(True)
ML_CORR_KEEP_DAILY_RUNS = editable("ML_CORR_KEEP_DAILY_RUNS", "How many of the latest successful correlation runs are kept in full. Older runs keep one per ISO week, same-day rows only.", group="Machine Learning")(7)


# ---------------------------------------------------------------------------
# Compute PC: power guard (compute/power.py, scheduled_tasks/check_compute_power.py, pc/windows/power-guard.ps1)
# ---------------------------------------------------------------------------

COMPUTE_HARD_LIMIT_HOURS = editable("COMPUTE_HARD_LIMIT_HOURS", "Hours after a TravelNet wake before the PC's power guard shuts it down, unless a lease runs longer.", group="Compute PC")(24)
COMPUTE_GRACE_MINUTES = editable("COMPUTE_GRACE_MINUTES", "Minutes the power guard waits after a boot that was not a TravelNet wake (power button, power restored, update restart) with nobody signed in before shutting down.", group="Compute PC")(60)
COMPUTE_LEASE_MAX_HOURS = editable("COMPUTE_LEASE_MAX_HOURS", "Longest single lease (POST /compute/lease) in hours. Leases can be renewed.", group="Compute PC")(168)
COMPUTE_WAKE_WINDOW_SECONDS = editable("COMPUTE_WAKE_WINDOW_SECONDS", "How recent a TravelNet wake must be for the PC's boot script to treat the boot as a wake and start the compute services.", group="Compute PC")(600)
COMPUTE_GUARD_SILENT_MINUTES = editable("COMPUTE_GUARD_SILENT_MINUTES", "Minutes without a power-guard heartbeat, while the PC answers on the network, before a push says the guard is silent.", group="Compute PC")(30)

COMPUTE_AWAY_MINUTES = editable("COMPUTE_AWAY_MINUTES", "Minutes a signed-in person's session must stay locked before the power guard treats them as away (the PC's normal shutdown rules then apply). Windows locks a session after its inactivity limit.", group="Compute PC")(120)

# ---------------------------------------------------------------------------
# Photo descriptions (ml/photos, flow describe-photos; plan: plans/PHOTO_DESCRIPTIONS.md in the docs)
# ---------------------------------------------------------------------------

PHOTO_DESC_ENABLED = editable("PHOTO_DESC_ENABLED", "Whether the weekly describe-photos run does anything. Off: no photos are described; the run still trains the location models that are ready.", group="Photo descriptions")(True)
PHOTO_DESC_MODEL = editable("PHOTO_DESC_MODEL", "Ollama vision model on the GPU PC that writes the descriptions.", group="Photo descriptions")("gemma3:12b-it-qat")
PHOTO_DESC_MAX_PER_RUN = editable("PHOTO_DESC_MAX_PER_RUN", "Most photos described in one run (about 17 s each, so 600 is about 3 hours).", group="Photo descriptions")(600)
PHOTO_DESC_LEASE_HOURS = editable("PHOTO_DESC_LEASE_HOURS", "Hours of lease the run sets so the power guard keeps the PC on while it works. Ended when the run finishes.", group="Photo descriptions")(4)
PHOTO_DESC_BURST_SECONDS = editable("PHOTO_DESC_BURST_SECONDS", "Photos taken within this many seconds of one already described at the same place are skipped as burst shots. 0 describes every photo.", group="Photo descriptions")(3)
PHOTO_DESC_IMAGE_PX = editable("PHOTO_DESC_IMAGE_PX", "Longest side, in pixels, of the copy sent to the PC (the stored photo is resized on the Pi first).", group="Photo descriptions")(1024)
PHOTO_DESC_MIN_GPU_SHARE = editable("PHOTO_DESC_MIN_GPU_SHARE", "Smallest share of the model that must be on the GPU (0 to 1). Below it the run restarts Ollama once, then stops with an alert.", group="Photo descriptions")(0.5)
PHOTO_DESC_WAKE_WAIT_MINUTES = editable("PHOTO_DESC_WAKE_WAIT_MINUTES", "Minutes to wait for the PC to answer over SSH after the run wakes it.", group="Photo descriptions")(10)
# Trevor-powered insights (briefs, explanations, triage, proposals). The master switch is checked by every background
# model call; off means none are made and cards show the last cached insight marked "paused". Interactive chat and the
# journal interview are not affected. Off until you turn it on. Trevor also pauses itself at the hard monthly cap.
TREVOR_INSIGHTS_ENABLED = editable("TREVOR_INSIGHTS_ENABLED", "Master switch for Trevor-powered insights. Off: no background model calls; cards show the last cached insight as paused. Chat and the journal interview stay on.", group="Trevor insights")(False)
TREVOR_INSIGHT_BRIEF = editable("TREVOR_INSIGHT_BRIEF", "Daily brief on the Overview page (needs the master switch).", group="Trevor insights")(True)
TREVOR_INSIGHT_ANOMALY = editable("TREVOR_INSIGHT_ANOMALY", "Suggested explanations on unusual-spending review cards (needs the master switch).", group="Trevor insights")(True)
TREVOR_INSIGHT_EXPLAIN = editable("TREVOR_INSIGHT_EXPLAIN", "Explain-this on cards and charts (needs the master switch).", group="Trevor insights")(True)
TREVOR_INSIGHT_TRIAGE = editable("TREVOR_INSIGHT_TRIAGE", "Failure triage written into alerts (needs the master switch).", group="Trevor insights")(True)
TREVOR_INSIGHT_FINANCE = editable("TREVOR_INSIGHT_FINANCE", "Finance proposals: names, categories, reconcile explanations (needs the master switch).", group="Trevor insights")(True)
TREVOR_INSIGHTS_SOFT_LIMIT_USD = editable("TREVOR_INSIGHTS_SOFT_LIMIT_USD", "Monthly spend on background insights (USD) at which a warning goes out at 80%. The last 30 days of all OpenAI use cost about $5, so this starts small.", group="Trevor insights")(3.0)
TREVOR_INSIGHTS_HARD_LIMIT_USD = editable("TREVOR_INSIGHTS_HARD_LIMIT_USD", "Monthly spend on background insights (USD) at which they pause until the next month or until you raise this.", group="Trevor insights")(5.0)

PHOTO_DESC_PUSH_TO_TREVOR = editable("PHOTO_DESC_PUSH_TO_TREVOR", "Send new descriptions to Trevor's search index after each run (and reconcile nightly).", group="Photo descriptions")(True)

# ---------------------------------------------------------------------------
# Device events: the iOS/watch app's battery samples and heartbeats
# (device_events/, POST /v1/device-events, scheduled_tasks/check_device_events.py)
# ---------------------------------------------------------------------------

DEVICE_EVENTS_MAX_ITEMS = editable("DEVICE_EVENTS_MAX_ITEMS", "Most items one POST /v1/device-events batch may hold. A larger batch is refused whole with 413 so the app can split it.", group="Device events")(200)
DEVICE_EVENTS_MAX_BYTES = editable("DEVICE_EVENTS_MAX_BYTES", "Largest request body, in bytes, POST /v1/device-events accepts (413 above it).", group="Device events")(256 * 1024)
DEVICE_EVENTS_RATE_LIMIT = editable("DEVICE_EVENTS_RATE_LIMIT", "Per-client rate limit on POST /v1/device-events, in slowapi form (for example 120/minute). Cloudflare should enforce a looser limit in front of it.", group="Device events")("120/minute")
DEVICE_CLOCK_SKEW_SECONDS = editable("DEVICE_CLOCK_SKEW_SECONDS", "How far, in seconds, a device's clock may differ from the server's before its items are flagged clock_skew (measured from the batch's sentAt when the app sends it, else from timestamps in the future).", group="Device events")(300)
DEVICE_HEARTBEAT_MISSING_HOURS = editable("DEVICE_HEARTBEAT_MISSING_HOURS", "Hours without a phone heartbeat before an alert says iOS may have stopped the app. The alert repeats every DEVICE_ALERT_REMINDER_HOURS and ends with a recovery note.", group="Device events")(12)
DEVICE_ALERT_REMINDER_HOURS = editable("DEVICE_ALERT_REMINDER_HOURS", "Hours between repeats of a device alert that is still unresolved.", group="Device events")(24)
DEAD_WATCH_STALE_HOURS = editable("DEAD_WATCH_STALE_HOURS", "Hours without a watch battery sample (while the phone keeps reporting) before the watch can be flagged as likely dead.", group="Device events")(6)
DEAD_WATCH_LOW_LEVEL = editable("DEAD_WATCH_LOW_LEVEL", "The watch's last known battery level (0 to 1) must be below this for it to be flagged as likely dead.", group="Device events")(0.10)
DEAD_WATCH_PHONE_ACTIVE_MINUTES = editable("DEAD_WATCH_PHONE_ACTIVE_MINUTES", "The phone counts as still reporting when the server heard a phone heartbeat or battery sample within this many minutes.", group="Device events")(120)
DEAD_WATCH_HEALTH_GRACE_MINUTES = editable("DEAD_WATCH_HEALTH_GRACE_MINUTES", "Heart-rate data arriving this many minutes after the watch's last battery sample proves the watch is alive, and cancels the flag.", group="Device events")(30)

# ---------------------------------------------------------------------------
# Documentation index for Trevor (docs_index/, flow index-docs-for-trevor; plan: plans/SEARCH_DOCS.md in the docs)
# ---------------------------------------------------------------------------

DOCS_INDEX_ENABLED = editable("DOCS_INDEX_ENABLED", "Whether the nightly flow builds the public documentation and sends it to Trevor's search_docs index.", group="Documentation index")(True)
DOCS_SOURCE_DIR = editable("DOCS_SOURCE_DIR", "Where the docs checkout is mounted (read-only) in the flow worker.", group="Documentation index")("/docs-src")
DOCS_SITE_URL = editable("DOCS_SITE_URL", "Public documentation site that search results link to.", group="Documentation index")("https://docs.travelnet.dev")
AUTOMATION_DOCS_PR = editable("AUTOMATION_DOCS_PR", "What the nightly sync-automation-docs flow does: off, shadow (build, check and log what would change) or live (open or update a docs pull request).", group="Documentation index")("shadow")
DOCS_SECTION_MAX_WORDS = editable("DOCS_SECTION_MAX_WORDS", "Longest section, in words, before it is split into overlapping parts.", group="Documentation index")(1200)


# ---------------------------------------------------------------------------
# Spend notes: the iOS Shortcut's "what did you buy" answers (spend_notes/, POST /v1/spend-notes)
# ---------------------------------------------------------------------------

SPEND_NOTES_MAX_BYTES = editable("SPEND_NOTES_MAX_BYTES", "Largest request body, in bytes, POST /v1/spend-notes accepts (413 above it).", group="Spend notes")(32 * 1024)
SPEND_NOTES_RATE_LIMIT = editable("SPEND_NOTES_RATE_LIMIT", "Per-client rate limit on POST /v1/spend-notes, in slowapi form (for example 30/minute).", group="Spend notes")("30/minute")
SPEND_NOTE_MATCH_HOURS = editable("SPEND_NOTE_MATCH_HOURS", "How many hours either side of a spend note a bank transaction may fall and still be paired with it (a date-only statement row gets a day more).", group="Spend notes")(36)
SPEND_NOTE_EXPIRE_DAYS = editable("SPEND_NOTE_EXPIRE_DAYS", "Days a spend note waits for its transaction before it is marked expired (the note is kept).", group="Spend notes")(7)
