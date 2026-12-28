from prefect import serve
from prefect.schedules import Cron

from config.schedules import FIXED_TIMEZONES, SCHEDULE_CONFIGS
from database.periods.accessor import resolve_timezone

from scheduled_tasks.get_fx import get_fx_flow
from scheduled_tasks.geocode_places import geocode_places_flow
from scheduled_tasks.cloudflare_db_backup import cloudflare_backup_db_flow
from scheduled_tasks.restore_test import restore_test_flow
from scheduled_tasks.check_flow_freshness import check_flow_freshness_flow
from scheduled_tasks.check_openai_budget import check_openai_budget_flow
from scheduled_tasks.check_trevor_answers import check_trevor_answers_flow
from scheduled_tasks.daily_heartbeat import daily_heartbeat_flow
from scheduled_tasks.refresh_trevor_replica import refresh_trevor_replica_flow
from scheduled_tasks.daily_brief import daily_brief_flow
from scheduled_tasks.detect_spend_anomalies import detect_spend_anomalies_flow
from scheduled_tasks.triage_failures import triage_failures_flow
from scheduled_tasks.weekly_spend_story import weekly_spend_story_flow
from scheduled_tasks.review_digest import review_digest_flow
from scheduled_tasks.backfill_gbp import backfill_gbp_flow
from scheduled_tasks.send_warn_error_log import send_warn_error_log_flow
from scheduled_tasks.reset_api_usage import reset_api_usage_flow
from scheduled_tasks.get_weather import get_weather_flow
from scheduled_tasks.backfill_place import backfill_place_flow
from scheduled_tasks.push_public_stats import push_public_stats_flow
from scheduled_tasks.send_cron_digest import send_cron_digest_flow
from scheduled_tasks.weekly_location_analysis import weekly_location_analysis_flow
from scheduled_tasks.detect_country_transitions import detect_country_transitions_flow
from scheduled_tasks.ml_location_daily import ml_location_daily_flow
from scheduled_tasks.ml_location_train import ml_location_train_flow
from scheduled_tasks.detect_timezone_transitions import detect_timezone_transitions_flow
from scheduled_tasks.detect_flights import detect_flights_flow
from scheduled_tasks.journal_reminder import (
    journal_reminder_schedule_flow,
    journal_reminder_notify_flow,
)
from scheduled_tasks.sync_journal_to_trevor import sync_journal_to_trevor_flow
from scheduled_tasks.describe_photos import describe_photos_flow, sync_photo_descriptions_flow
from scheduled_tasks.index_docs import index_docs_flow
from scheduled_tasks.sync_automation_docs import sync_automation_docs_flow
from scheduled_tasks.send_transaction_reminder import send_transaction_reminder_flow
from scheduled_tasks.get_fx_up_to_date import get_fx_up_to_date_flow
from scheduled_tasks.check_health_gaps import check_health_gaps_flow
from scheduled_tasks.recover_health_gaps import recover_health_gaps_flow
from scheduled_tasks.backfill_health_gaps import backfill_health_gaps_flow
from scheduled_tasks.backup_db import backup_db_flow
from scheduled_tasks.flag_location_noise import flag_location_noise_flow
from scheduled_tasks.retroactive_location_scan import retroactive_location_scan_flow
from scheduled_tasks.check_watchdog import check_watchdog_flow
from scheduled_tasks.poll_shelly import poll_shelly_flow
from scheduled_tasks.check_compute_power import check_compute_power_flow
from scheduled_tasks.check_device_events import check_device_events_flow
from scheduled_tasks.refresh_clean_track import refresh_clean_track_flow
from scheduled_tasks.rescan_sub_places import rescan_sub_places_flow
from scheduled_tasks.compute_feature_correlations import compute_feature_correlations_flow
from scheduled_tasks.build_public_explorer import build_public_explorer_flow
from scheduled_tasks.daily_summary.compute import compute_daily_summary_flow
from scheduled_tasks.daily_summary.health import compute_health_flow
from scheduled_tasks.daily_summary.location import compute_location_flow
from scheduled_tasks.daily_summary.pi import compute_pi_flow
from scheduled_tasks.daily_summary.transactions import backfill_transactions_in_summary_flow
from scheduled_tasks.daily_summary.weather import backfill_weather_in_summary_flow
from scheduled_tasks.categorise_transactions import categorise_transactions_flow
from scheduled_tasks.evaluate_categoriser import evaluate_categoriser_flow
from scheduled_tasks.sync_bank_accounts import sync_bank_accounts_flow
from scheduled_tasks.reconcile_bank_accounts import reconcile_bank_accounts_flow
from scheduled_tasks.sleep_reminder import sleep_reminder_notify_flow, sleep_reminder_schedule_flow


def get_current_timezone() -> str:
    try:
        from database.connection import get_conn
        with get_conn(read_only=True) as conn:
            row = conn.execute(
                "SELECT to_tz FROM transition_timezone ORDER BY transitioned_at DESC LIMIT 1"
            ).fetchone()
            if row:
                return row[0]
    except Exception:
        pass
    from database.periods.accessor import home_timezone
    return home_timezone()


FLOW_REGISTRY = {
    "get-fx-daily":                get_fx_flow,
    "get-fx-up-to-date":           get_fx_up_to_date_flow,
    "reset-api-usage":             reset_api_usage_flow,
    "geocode-places":              geocode_places_flow,
    "backfill-place":              backfill_place_flow,
    "weekly-location-analysis":    weekly_location_analysis_flow,
    "detect-country-transitions":  detect_country_transitions_flow,
    "detect-timezone-transitions": detect_timezone_transitions_flow,
    "detect-flights":              detect_flights_flow,
    "get-weather":                 get_weather_flow,
    "backfill-gbp":                backfill_gbp_flow,
    "send-transaction-reminder":   send_transaction_reminder_flow,
    "check-health-gaps":           check_health_gaps_flow,
    "recover-health-gaps":         recover_health_gaps_flow,
    "backfill-health-gaps":        backfill_health_gaps_flow,
    "journal-reminder-schedule":        journal_reminder_schedule_flow,
    "journal-reminder-notify":          journal_reminder_notify_flow,
    "sync-journal-to-trevor":           sync_journal_to_trevor_flow,
    "describe-photos":             describe_photos_flow,
    "sync-photo-descriptions-to-trevor": sync_photo_descriptions_flow,
    "index-docs-for-trevor":       index_docs_flow,
    "sync-automation-docs":        sync_automation_docs_flow,
    "send-warn-error-log":         send_warn_error_log_flow,
    "send-cron-digest":            send_cron_digest_flow,
    "backup-db":                   backup_db_flow,
    "backup-db-to-cloudflare":     cloudflare_backup_db_flow,
    "restore-test":                restore_test_flow,
    "check-flow-freshness":        check_flow_freshness_flow,
    "check-openai-budget":         check_openai_budget_flow,
    "check-trevor-answers":        check_trevor_answers_flow,
    "daily-heartbeat":             daily_heartbeat_flow,
    "refresh-trevor-replica":      refresh_trevor_replica_flow,
    "daily-brief":                 daily_brief_flow,
    "detect-spend-anomalies":      detect_spend_anomalies_flow,
    "triage-failures":             triage_failures_flow,
    "weekly-spend-story":          weekly_spend_story_flow,
    "review-digest":               review_digest_flow,
    "push-public-stats":           push_public_stats_flow,
    "identify-location-noise":     flag_location_noise_flow,
    "rescan-sub-places":           rescan_sub_places_flow,
    "retroactive-location-scan":   retroactive_location_scan_flow,
    "check-watchdog":              check_watchdog_flow,
    "poll-shelly":                 poll_shelly_flow,
    "ml-location-daily":           ml_location_daily_flow,
    "ml-location-train":           ml_location_train_flow,
    "compute-daily-summary":       compute_daily_summary_flow,
    "daily-summary-health":        compute_health_flow,
    "daily-summary-location":      compute_location_flow,
    "daily-summary-pi":            compute_pi_flow,
    "daily-summary-transactions":  backfill_transactions_in_summary_flow,
    "daily-summary-weather":       backfill_weather_in_summary_flow,
    "categorise-transactions":     categorise_transactions_flow,
    "evaluate-categoriser":        evaluate_categoriser_flow,
    "sync-bank-accounts":          sync_bank_accounts_flow,
    "reconcile-bank-accounts":     reconcile_bank_accounts_flow,
    "compute-feature-correlations": compute_feature_correlations_flow,
    "build-public-explorer":       build_public_explorer_flow,
    "check-compute-power":         check_compute_power_flow,
    "check-device-events":         check_device_events_flow,
    "refresh-clean-track":         refresh_clean_track_flow,
    "sleep-reminder-schedule":     sleep_reminder_schedule_flow,
    "sleep-reminder-notify":       sleep_reminder_notify_flow,
}


def _deployment_tags(flow) -> list[str]:
    """Auto-derive tags from the flow object. 'notifies' is added when the
    flow has notify_on_completion registered as a completion or failure hook."""
    from notifications import notify_on_completion, log_on_success as _notify
    tags = []
    all_hooks = list(getattr(flow, "on_completion_hooks", None) or []) + \
                list(getattr(flow, "on_failure_hooks",   None) or [])
    if _notify in all_hooks:
        tags.append("notifies")
    return tags


if __name__ == "__main__":
    current_tz = get_current_timezone()
    deployments = [
        FLOW_REGISTRY[name].to_deployment(
            name=FLOW_REGISTRY[name].name,
            schedule=Cron(cron, timezone=resolve_timezone(FIXED_TIMEZONES[name]) if name in FIXED_TIMEZONES else current_tz) if cron else None,
            description=desc,
            tags=_deployment_tags(FLOW_REGISTRY[name]),
        )
        for name, (cron, desc) in SCHEDULE_CONFIGS.items()
    ]
    from ticker import start_ticker
    start_ticker()   # the 5 to 15 minute jobs run here, not in Prefect (see ticker.py)
    from database.review.place_refresh import start_place_refresh
    start_place_refresh()   # Location review cards follow place edits (see database/review/place_refresh.py)
    serve(*deployments)
