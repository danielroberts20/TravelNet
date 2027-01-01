"""
config/schedules.py
~~~~~~~~~~~~~~~~~~~~
Pure schedule data — deployment names, cron expressions, and descriptions.
No flow imports. Imported by both deployments.py (to build deployments) and
update_timezone.py (to update deployment schedules via the Prefect API).
Keeping this separate breaks the circular import that would arise if
update_timezone.py imported from deployments.py.
"""

# {deployment_name: (cron_expression_or_None, description)}
# None cron = manual-only deployment (no automatic schedule).
from config.general import JOURNAL_SCHEDULE_HOUR


SCHEDULE_CONFIGS = {
    # FX rates
    "get-fx-daily":                     ("0 2 * * *",               "Daily FX rate retrieval for previous day"),
    "get-fx-up-to-date":                ("0 3 8,15,22,28 * *",      "Backfill any missing FX dates up to today"),
    "reset-api-usage":                  ("0 0 1 * *",               "Reset monthly API call counters on the 1st"),

    # Location & geocoding
    "geocode-places":                   ("30 4 * * *",              "Daily reverse geocoding of uncoded places"),
    "backfill-place":                   ("15 5 * * *",              "Daily backfill of place_id on health/transaction rows"),
    "identify-location-noise":          ("0 4 * * *",               "Daily retroactive flagging of noisy location points (ingest flags new points in real time)"),
    "rescan-sub-places":                ("10 5 * * *",              "Nightly: work out again which sub-places each visit touched (after noise flagging)"),
    "retroactive-location-scan":        ("15 3 */2 * *",            "Every other night: retroactive scan for missed location stays"),

    # Weekly location analysis (Sunday)
    "weekly-location-analysis":         ("45 3 * * 0",              "Weekly: geocode new places then detect timezone/country transitions"),

    # Manual-only subflow re-runs
    "detect-country-transitions":       (None,                      "Manual: detect country crossings from location history"),
    "detect-timezone-transitions":      (None,                      "Manual: detect IANA timezone changes from location history"),
    "detect-flights":                   ("30 7 * * *",              "Daily: ask in the Review queue about plane-speed moves that no recorded flight explains"),

    # Weather
    "get-weather":                      ("30 5 * * *",              "Retroactive weather fetch for previous days (configurable)."),

    # Transactions & finance
    "backfill-gbp":                     ("30 2 * * *",              "Daily backfill of NULL amount_gbp values using stored FX rates"),
    "send-transaction-reminder":        ("0 8 2 * *",               "Monthly push notification to upload transactions"),
    "categorise-transactions":          ("0 3 3,10,17,24 * *",               "Use LLM-based classification to add categories to transaction data"),
    "evaluate-categoriser":             ("45 10 * * 1",            "Weekly: score categorisation against reviewed transactions (no OpenAI call)"),
    "reconcile-bank-accounts":          ("40 5 * * *",              "Daily: compare each bank API account with its manual statement uploads and raise review-queue flags for disagreements"),
    "sync-bank-accounts":               ("20 * * * *",               "Hourly: fetch bank API transactions (shadow accounts to staging, live accounts to transactions)"),

    # Health
    "check-health-gaps":                ("0 9 * * *",               "Daily check for missing or partial health metric days"),
    "recover-health-gaps":              (None,                      "Manual: Pull confirmed health gaps from the phone (HAE server). Notifies you to start it"),
    "backfill-health-gaps":             (None,                      "Manual: Scan the whole health history for gaps (dry run unless write=true)"),

    # Journal
    "journal-reminder-schedule":        (f"0 {JOURNAL_SCHEDULE_HOUR} * * *", "Plan today's journal nudge (daily quick-entry, or the weekly backlog catch-up) for a learned quiet moment"),
    "journal-reminder-notify":          (None,                      "Manual: Send a journal reminder. Scheduled by the schedule flow"),
    "sync-journal-to-trevor":           ("30 4 * * *",             "Nightly full reconcile of journal_entries into Trevor's vector store"),

    # Photo descriptions (GPU PC)
    "describe-photos":                  ("5 10 * * 0",             "Weekly (Sunday 10:05 UK time): describe new photos on the GPU PC and push the text to Trevor, then train the location models that are ready"),
    "sync-photo-descriptions-to-trevor": ("40 4 * * *",            "Nightly full reconcile of visible photo descriptions into Trevor's index"),
    "sync-automation-docs":             ("10 5 * * *",             "Nightly: describe the shortcuts, widgets and flows and propose the Automation docs pages (shadow by default)"),
    "index-docs-for-trevor":            ("50 4 * * *",             "Nightly: build the public documentation, scan it, and send it to Trevor's search_docs index"),

    # Notifications & digests
    "send-warn-error-log":              ("0 6 * * *",               "Daily flush and email of WARNING/ERROR log digest"),
    "send-cron-digest":                 ("0 9 * * *",               "Daily safety-net flush of cron job digest"),

    # Backups
    "backup-db":                        ("0 1 * * *",               "Daily local DB snapshot with 28-day retention"),
    "backup-db-to-cloudflare":          ("0 3 * * 6",               "Weekly (Saturday): backup of database to Cloudflare"),

    "restore-test":                     ("0 4 5 * *",               "Monthly dry-run restore of the newest R2 backup (download, decrypt, decompress, integrity check, row counts)"),

    # Stats
    "push-public-stats":                ("0 7 * * *",               "Daily push of public_stats.json to GitHub"),

    "check-flow-freshness":             ("30 9 * * *",              "Daily: alert if any scheduled flow has not succeeded within 3x its normal gap"),

    "check-openai-budget":              ("10 10 * * *",            "Daily: warn when the estimated OpenAI credit drops below OPENAI_CREDIT_LOW"),

    "check-trevor-answers":             ("30 10 * * 1",            "Weekly: ask Trevor ten fixed questions and warn if any answer is wrong"),

    # Reliability
    "daily-heartbeat":                  ("0 8 * * *",               "Daily: one calm push saying whether every source is reporting (red is time-sensitive)"),
    "refresh-trevor-replica":           ("50 6 * * *",              "Daily: copy travel.db to the read replica Trevor's background jobs read (online backup, checked, atomic)"),
    "daily-brief":                      ("20 8 * * *",              "Daily: send yesterday's facts to Trevor for the Overview brief (skipped while the Trevor insights switch or the brief toggle is off)"),
    "detect-spend-anomalies":           ("25 8 * * *",              "Daily: put unusually high payments and days on the Finance review card (a rule), then ask Trevor for a suggested explanation on cards a week old (the anomaly toggle)"),
    "triage-failures":                  ("*/30 * * * *",            "Every 30 minutes: ask Trevor for a short note on flow runs that failed in the last 24 hours (skipped while the switch or the triage toggle is off)"),
    "review-digest":                    ("55 5 * * *",              "Daily, after the 05:40 reconcile: one push with what is new in the review queue, what rules handled and how many items are open (nothing sent when there is nothing to say)"),
    "weekly-spend-story":               ("30 8 * * 1",              "Mondays: send the latest week of spending (vs the four before, unusual days, month pace) to Trevor for the Finance overview story (skipped while the switch or the finance toggle is off)"),

    # Watchdog
    "check-watchdog":                  (None,              "Manual: check for a recent Watchdog heartbeat and ping the dead-man's switch. Runs every 5 minutes from the worker's ticker, not Prefect"),

    # Power
    "poll-shelly":                     (None,              "Manual: poll the Shelly plug for power readings. Runs every 5 minutes from the worker's ticker, not Prefect"),

    # Location models (before the daily summary at 08:00)
    "ml-location-daily":                ("50 7 * * *",              "Daily: rebuild the location feature layer for the last 7 days and run the location models"),
    "ml-location-train":                (None,                      "Manual: train the location models on the GPU PC (check_only=true sends a made-up model there and back). Weekly training runs inside describe-photos, in the same PC session"),

    # Daily summary
    "compute-daily-summary":            ("0 8 * * *",               "Compute health, location and Pi domains for the daily summary"),
    "daily-summary-transactions":       ("30 8 4 * *",              "Compute & backfill transaction domain for the daily summary"),
    "daily-summary-weather":            ("0 6 * * *",             "Compute & backfill weather domain for the daily summary"),
    "daily-summary-health":             (None,                      "Manual: Compute health domain for the daily summary"),
    "daily-summary-location":           (None,                      "Manual: Compute location domain for the daily summary"),
    "daily-summary-pi":                 (None,                      "Manual: Compute Pi domain for the daily summary"),

    # Machine learning (after the daily summary at 08:00 and the health-gap check at 09:00; :40 avoids the
    # host health monitor's quarter-hour ticks)
    "compute-feature-correlations":     ("40 9 * * *",              "Daily: feature correlations for the Dashboard's ML page"),

    # Public website Explorer file (after the correlations; :50 avoids the health monitor's ticks)
    "build-public-explorer":            ("50 9 * * *",              "Daily: build and check the public Explorer file (weekly aggregates); push it when PUBLIC_EXPLORER_PUSH is on"),

    # Compute PC power guard (minutes clear of the health monitor's quarter-hour ticks)
    "check-compute-power":             (None,              "Manual: push when the PC's power guard is silent, or the PC nears or passes its deadline. Runs every 15 minutes from the worker's ticker, not Prefect"),
    "check-device-events":             (None,              "Manual: check the iOS app's phone heartbeat and the likely-dead-watch flag, and push what is wrong. Runs every 15 minutes from the worker's ticker, not Prefect"),

    # Location map (off the health monitor's quarter-hour ticks)
    "refresh-clean-track":             (None,              "Manual: clean the last 12 hours of GPS for the maps. Runs every 10 minutes from the worker's ticker, not Prefect"),

    # Sleep reminder
    "sleep-reminder-schedule":          ("0 12 * * *",              "Calculate and schedule sleep reminder for tonight"),
    "sleep-reminder-notify":            (None,                      "Manual: Send sleep reminder. Scheduled by the schedule flow")
}


# Jobs run by the in-worker ticker (ticker.py) instead of Prefect: they fire every 5 to 15 minutes and did about 90% of
# all Prefect runs for under 7 seconds of work each. Cron in UTC; each also has a manual-only deployment above.
TICKER_SCHEDULES = {
    "check-watchdog":      ("*/5 * * * *",        "Check for recent Watchdog heartbeat; ping the dead-man's switch"),
    "poll-shelly":         ("*/5 * * * *",        "Poll Shelly device for power readings"),
    "check-compute-power": ("7,22,37,52 * * * *", "Push when the PC's power guard is silent or the PC nears its deadline"),
    "check-device-events": ("11,26,41,56 * * * *", "Push when the phone's heartbeat is missing or the watch looks dead (iOS app uploads)"),
    "refresh-clean-track": ("3-59/10 * * * *", "Clean the last 12 hours of GPS for the Location map and journal day map"),
}


# Deployments whose schedule stays in a fixed timezone instead of following the trip's timezone. update_timezone.py
# leaves these alone. describe-photos must run inside the GPU PC's Windows active hours (10:00 to 02:00 UK time), so
# a Windows Update restart does not cut a run short. The PC lives at home, so the pin is the marker "home": the home
# timezone of the current period (database/periods/accessor.py resolve_timezone). Any IANA name is also allowed.
FIXED_TIMEZONES = {
    "describe-photos": "home",
}
