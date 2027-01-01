"""
database/setup.py
~~~~~~~~~~~~~~~~~
Database initialisation entry point.

TABLE_REGISTRY lists every BaseTable instance in dependency order:
- places must be first (FK target for all place_id columns)
- location_overland and location_shortcuts must precede the unified view
- known_places must precede place_visits (FK)
- known_places must precede sub_places (FK)
- The unified view is initialised last via location_table.init_unified_view()
"""
from config.editable import log_config_summary
from database.base import BaseTable
from models.telemetry import Log


from database.connection import get_conn
from database.places.table import table as places_table
from database.schema_version.table import table as schema_version_table
from database.periods.table import HOME_DEFAULT_TIMEZONE, table as periods_table
from database.periods.accessor import sync_travel_start_from_settings
from database.cellular.table import table as cellular_table, CellularRecord
from database.exchange.table import table as fx_table
from database.location.table import table as location_table, LocationRecord
from database.transition.timezone.table import table as transition_timezone_table
from database.transition.country.table import table as transition_country_table
from database.health.table import table as health_table
from database.flights.table import table as flights_table
from database.health.heart_rate.table import table as heart_rate_table
from database.health.sleep.table import table as sleep_table
from database.health.workouts.table import table as workouts_table
from database.health.gap_events.table import table as health_gap_events_table
from database.health.mood.table import table as mood_table
from database.journal.table import table as journal_table
from database.transaction.table import table as transactions_table
from database.transaction.upload_log import table as upload_log_table
from database.transaction.feedback import table as category_feedback_table
from database.transaction.decisions import table as category_decisions_table
from database.transaction.aliases import table as transaction_aliases_table
from database.transaction.merchant_groups import table as merchant_groups_table
from database.review.queue import table as review_queue_table
from database.review.actions import table as review_actions_table
from database.review.place_changes import table as place_changes_table
from database.review.rules import table as review_rules_table
from database.banking.accounts import table as bank_accounts_table
from database.banking.balance_checks import table as bank_balance_checks_table
from database.banking.staging import table as transactions_staging_table
from database.transaction.manual import table as transactions_manual_table
from database.triggers.table import table as trigger_table
from database.location.overland.table import table as overland_table
from database.location.gap_annotations.table import table as gap_annotations_table
from database.location.known_places.table import table as known_places_table
from database.location.sub_places.table import table as sub_places_table
from database.location.visit_sub_places.table import table as visit_sub_places_table
from database.location.visit_sub_place_status.table import table as visit_sub_place_status_table
from database.location.noise.table import table as noise_table
from database.location.track.table import table as track_table
from database.location.clean.table import table as clean_track_table
from database.location.hours.table import table as location_hours_table
from database.weather.table import table as weather_table
from database.weather.fetch_log import weather_fetch_log
from database.logging.digest.table import table as log_digest_table
from database.logging.daily.table import table as daily_cron_table
from database.ml.table import table as ml_table
from database.ml.location_segments import table as ml_location_segments_table
from database.ml.day_embeddings import table as ml_day_embeddings_table
from database.ml.destination_profiles import table as ml_destination_profiles_table
from database.ml.causal_graph import table as ml_causal_graph_table
from database.ml.correlations import table as ml_correlations_table
from database.ml.model_store import table as ml_model_store_table
from database.ml.features import table as ml_features_table
from database.ml.cells import table as ml_cells_table
from database.ml.place_types import table as ml_place_types_table
from database.ml.trip_states import table as ml_trip_states_table
from database.ml.settling import table as ml_settling_table
from database.compute.power import table as compute_power_table
from database.watchdog.table import table as watchdog_table
from database.power.table import table as power_table
from database.photos.table import table as photo_table
from database.photos.files import table as photo_files_table
from database.summary.table import table as daily_summary_table
from database.cost_of_living.table import table as cost_of_living_table
from database.device_events.table import table as device_events_table
from database.device_events.tokens import table as device_tokens_table
from database.device_events.derived import table as device_derived_table
from database.spend_notes.table import table as spend_notes_table
from database.openai_credit.table import table as openai_credit_table

TABLE_REGISTRY: list[BaseTable] = [
    places_table,           # Must be first — FK target for all place_id columns
    schema_version_table,   # schema ledger
    cellular_table,
    fx_table,
    location_table,         # location_shortcuts
    health_table,
    heart_rate_table,
    sleep_table,
    workouts_table,
    health_gap_events_table,
    flights_table,
    mood_table,
    journal_table,          # journal_entries (FK → places)
    transactions_table,
    upload_log_table,
    category_feedback_table,
    category_decisions_table,     # what the categorise flow wrote and what was there before (undo, shadow mode)
    transaction_aliases_table,    # friendly names and known places for transactions (side tables, no FKs)
    merchant_groups_table,        # merchants the owner combined into one (side tables, no FKs)
    review_queue_table,           # shared by the Finance, Location and Health hubs
    review_actions_table,         # audit log of every decision on a review item (with before and after values)
    review_rules_table,           # opt-in rules: always dismiss / accept / snooze items with this exact pattern
    bank_accounts_table,          # before transactions_staging (FK)
    bank_balance_checks_table,    # daily comparison of our rows with the bank's balance (FK → bank_accounts)
    transactions_staging_table,
    transactions_manual_table,    # manual rows a live bank account now owns, kept for reconciliation
    trigger_table,
    overland_table,
    gap_annotations_table,
    known_places_table,     # known_places + place_visits (must follow places_table)
    sub_places_table,       # sub_place_types + sub_places (must follow known_places_table)
    place_changes_table,    # places edited since their review cards were worked out (triggers on the two above)
    visit_sub_places_table, # which sub-places each visit touched (must follow sub_places_table)
    visit_sub_place_status_table,  # whether each visit's sub-place is known
    weather_table,
    weather_fetch_log,
    log_digest_table,
    daily_cron_table,
    ml_table,
    ml_location_segments_table,
    ml_day_embeddings_table,
    ml_destination_profiles_table,
    ml_causal_graph_table,
    ml_correlations_table,
    ml_model_store_table,   # ml_model_status, ml_predictions, ml_labels
    ml_features_table,      # ml_stay_points, ml_hour_facts, ml_day_facts (derived from GPS)
    ml_cells_table,         # ml_cell_days (movement novelty)
    ml_place_types_table,   # ml_place_types, ml_place_groupings
    ml_trip_states_table,   # ml_trip_states, ml_trip_days (learned trip phases)
    ml_settling_table,      # ml_settling_curves (settling in after moves)
    compute_power_table,
    noise_table,
    track_table,
    clean_track_table,      # location_track_clean, location_clean_days (GPS cleaning)
    location_hours_table,   # location_hours, location_stay_shapes (must follow Overland, Shortcuts and noise: triggers)
    transition_timezone_table,
    transition_country_table,
    watchdog_table,
    power_table,
    photo_table,
    photo_files_table,      # photo_files (FK → photo_metadata)
    periods_table,          # before daily_summary: period_id is backfilled from it
    daily_summary_table,
    cost_of_living_table,
    device_tokens_table,    # device_tokens (hashed, write-only upload tokens for the iOS app)
    device_events_table,    # device_battery_samples, device_heartbeats (raw)
    device_derived_table,   # derived_watch_status, device_alert_state (recomputable)
    spend_notes_table,      # spend_notes (Shortcut "what did you buy" answers, matched to transactions later)
    openai_credit_table,    # openai_credit_entries (balances typed on the Dashboard)
]


def init_db() -> None:
    """Initialise all DB tables and views.

    Calls init() on every table in TABLE_REGISTRY, then creates the unified
    location view (which depends on both location_shortcuts and location_overland).
    """
    for t in TABLE_REGISTRY:
        t.init()

    # Must be last — depends on location_shortcuts and location_overland tables
    location_table.init_unified_view()
    noise_table.init_clean_view()
    noise_table.init_unified_clean_view()
    track_table.init_view()
    known_places_table.init_cleaned_view()
    daily_summary_table.init_complete_view()
    sync_travel_start_from_settings()        # the setting is still the editable source of the start
    periods_table.backfill_daily_summary()   # derived column; only fills NULLs

    log_config_summary()

    with get_conn() as conn:
        count = conn.execute("SELECT COUNT(*) FROM transition_timezone").fetchone()[0]
        if count == 0:
            conn.execute("""
                INSERT INTO transition_timezone
                    (transitioned_at, from_tz, to_tz, from_offset, to_offset)
                VALUES ('2020-01-01T00:00:00Z', NULL, ?, NULL, '+00:00')
            """, (HOME_DEFAULT_TIMEZONE,))


def insert_log(log: Log) -> None:
    """Insert a single Shortcuts telemetry log row (location + cellular state)."""
    location_id = location_table.insert(LocationRecord(
        timestamp=log.timestamp,
        latitude=log.latitude,
        longitude=log.longitude,
        device=log.device,
        altitude=log.altitude,
        is_locked=log.is_locked,
        battery=log.battery,
        is_charging=log.is_charging,
        is_connected_charger=log.is_connected_charger,
        bssid=log.BSSID,
        rssi=log.RSSI,
    ))
    cellular_table.insert_batch(log.cellular_states, location_id)
