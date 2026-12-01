#!/bin/bash
#
# restore_db_host.sh — swap in a staged, verified database, safely. Runs on the Pi host as root.
#
# Triggered by systemd (restore-db.path) when the API writes <data>/restore/request.txt after you confirm a
# restore in the Dashboard. The API container cannot do this itself: the worker and the Dashboard also hold the
# database open, and nothing inside one container can stop the others. So the swap happens here:
#
#   1. validate the request (checksum matches the staged file, request is recent) — containers untouched if not
#   2. enter Watchdog maintenance mode (so it does not "recover" the stopped containers)
#   3. stop the services that open the database
#   4. re-verify the staged file (checksum, integrity_check, expected tables) — nothing else can touch it now
#   5. move the current travel.db (+ -wal/-shm) aside, whole, into restore/pre_restore_<UTC>/   <- the undo
#   6. rename the staged file into place (same filesystem: atomic) and check it is byte-identical
#   7. start the services, wait for the API to answer; if it does not, roll everything back
#   8. leave maintenance mode, notify, write restore/status.json
#
# Overrides (tests only; defaults are the production values):
#   TRAVELNET_ENV_FILE, TRAVELNET_COMPOSE_DIR, TRAVELNET_DATA_DIR, RESTORE_SERVICES, HEALTH_URL,
#   HEALTH_WAIT_S, HEALTH_POLL_S, REQUEST_MAX_AGE_S

set -u

ENV_FILE=${TRAVELNET_ENV_FILE:-/home/dan/services/TravelNet/server/.env}
COMPOSE_DIR=${TRAVELNET_COMPOSE_DIR:-/home/dan/services/TravelNet/server}
DATA_DIR=${TRAVELNET_DATA_DIR:-/mnt/ssd/docker/services/travelnet/data}
SERVICES=${RESTORE_SERVICES:-"ingest prefect-worker dashboard"}
HEALTH_URL=${HEALTH_URL:-http://127.0.0.1:8000/}
HEALTH_WAIT_S=${HEALTH_WAIT_S:-120}
HEALTH_POLL_S=${HEALTH_POLL_S:-3}
REQUEST_MAX_AGE_S=${REQUEST_MAX_AGE_S:-3600}

RESTORE_DIR="$DATA_DIR/restore"
REQUEST="$RESTORE_DIR/request.txt"
STAGED="$RESTORE_DIR/staged.db"
STATUS="$RESTORE_DIR/status.json"
DB="$DATA_DIR/travel.db"

log() { echo "$(date -u +%FT%TZ) $*"; }

# status.json is read by the API (and shown in the Dashboard). Messages are plain ASCII: no JSON escaping needed.
write_status() {
    local state=$1 message=$2
    printf '{"state":"%s","message":"%s","at":"%s","snapshot":"%s"}\n' \
        "$state" "$message" "$(date -u +%FT%TZ)" "${SNAP_DIR:-}" > "$STATUS.tmp" && mv "$STATUS.tmp" "$STATUS"
}

notify() {
    [ -n "${CUSTOM_NOTIFICATION_TIME_SENSITIVE:-}" ] || return 0
    curl -s -X POST "$CUSTOM_NOTIFICATION_TIME_SENSITIVE" -H "Content-Type: application/json" \
        -d "{\"title\": \"TravelNet\", \"text\": \"$1\"}" --max-time 10 >/dev/null || true
}

# Watchdog maintenance mode. The URL and token come from .env; the token goes in on stdin, never in argv.
maintenance() {
    local method=$1 cfg=""
    [ -n "${WATCHDOG_MAINTENANCE_URL:-}" ] || return 0
    [ -n "${WATCHDOG_ADMIN_TOKEN:-}" ] && cfg="header = \"Authorization: Bearer $WATCHDOG_ADMIN_TOKEN\""
    printf '%s\n' "$cfg" | curl -s -K - -X "$method" "$WATCHDOG_MAINTENANCE_URL" --max-time 5 >/dev/null || true
}

api_up() {
    local code
    code=$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 "$HEALTH_URL" 2>/dev/null || true)
    case "$code" in ''|000) return 1 ;; esac
    return 0
}

wait_for_api() {
    local deadline=$((SECONDS + HEALTH_WAIT_S))
    while [ "$SECONDS" -lt "$deadline" ]; do
        api_up && return 0
        sleep "$HEALTH_POLL_S"
    done
    return 1
}

sha_of() { sha256sum "$1" | cut -d' ' -f1; }

start_services() { (cd "$COMPOSE_DIR" && docker compose start $SERVICES); }

SNAP_DIR=""
mkdir -p "$RESTORE_DIR"
exec 9>"$RESTORE_DIR/.lock"
flock -n 9 || { log "Another restore is running; exiting."; exit 0; }

[ -f "$REQUEST" ] || { log "No request file; nothing to do."; exit 0; }
source "$ENV_FILE" 2>/dev/null || true      # notification and Watchdog settings

# ── 1. Read and validate the request (strict patterns: the file is written by a container) ──────────────────
want_sha=$(grep -E '^sha256=[0-9a-f]{64}$' "$REQUEST" | head -n1 | cut -d= -f2)
requested_at=$(grep -E '^requested_at=[0-9]{1,12}$' "$REQUEST" | head -n1 | cut -d= -f2)
rm -f "$REQUEST"        # consumed: the .path unit must not fire again for this request

reject() {
    log "Request rejected: $1"
    write_status "rejected" "$1"
    notify "DB restore rejected: $1"
    exit 0
}

[ -n "$want_sha" ] && [ -n "$requested_at" ] || reject "malformed request"
age=$(( $(date +%s) - requested_at ))
{ [ "$age" -ge 0 ] && [ "$age" -le "$REQUEST_MAX_AGE_S" ]; } || reject "request is stale"
{ [ -f "$STAGED" ] && [ ! -L "$STAGED" ]; } || reject "no staged database"
[ "$(sha_of "$STAGED")" = "$want_sha" ] || reject "staged database does not match the request"

log "Restore requested and validated (sha256 ${want_sha:0:12}…)."
write_status "running" "restore started"
notify "Restoring the database: services are stopping, back in a couple of minutes"

# ── 2-3. Maintenance mode, then stop everything that opens the database ─────────────────────────────────────
maintenance POST
if ! (cd "$COMPOSE_DIR" && docker compose stop $SERVICES); then
    start_services || true
    maintenance DELETE
    write_status "failed" "could not stop the services; nothing was changed"
    notify "DB restore failed: could not stop the services. Nothing was changed."
    exit 1
fi

# Put things back as they were and report. $1 = message. Used for every failure after this point.
give_up_unchanged() {
    start_services || true
    maintenance DELETE
    write_status "failed" "$1; the database was not changed"
    notify "DB restore failed: $1. The database was not changed."
    exit 1
}

# ── 4. Re-verify now that nothing can write to the staged file ──────────────────────────────────────────────
[ "$(sha_of "$STAGED")" = "$want_sha" ] || give_up_unchanged "staged file changed after the request"
[ "$(sqlite3 -readonly "$STAGED" 'PRAGMA integrity_check;' 2>/dev/null | head -n1)" = "ok" ] \
    || give_up_unchanged "staged database failed the integrity check"
have=$(sqlite3 -readonly "$STAGED" \
    "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN ('location_overland','transactions','health_quantity');" 2>/dev/null)
[ "$have" = "3" ] || give_up_unchanged "staged database is missing core tables"

# ── 5. Move the current database aside, whole (this is the undo) ────────────────────────────────────────────
SNAP_DIR="$RESTORE_DIR/pre_restore_$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$SNAP_DIR"
for f in "$DB" "$DB-wal" "$DB-shm"; do
    [ -e "$f" ] && mv "$f" "$SNAP_DIR/"
done

# Undo steps 5-6 (the swap) and bring the old database back. Used when the new one does not come up.
roll_back() {
    log "Rolling back: $1"
    (cd "$COMPOSE_DIR" && docker compose stop $SERVICES) || true
    [ -e "$DB" ] && mv "$DB" "$RESTORE_DIR/failed_restore_$(date -u +%Y%m%dT%H%M%SZ).db"
    rm -f "$DB-wal" "$DB-shm"
    for f in travel.db travel.db-wal travel.db-shm; do
        [ -e "$SNAP_DIR/$f" ] && mv "$SNAP_DIR/$f" "$DATA_DIR/$f"
    done
    start_services || true
    maintenance DELETE
    write_status "rolled_back" "$1; the previous database was put back"
    notify "DB restore rolled back: $1. The previous database is back in place."
    exit 1
}

# ── 6. Swap (atomic rename within one filesystem), then prove it is the file we verified ────────────────────
mv "$STAGED" "$DB" || roll_back "could not move the restored database into place"
sync
[ "$(sha_of "$DB")" = "$want_sha" ] || roll_back "restored file does not match its checksum"

# ── 7. Start and wait for the API ───────────────────────────────────────────────────────────────────────────
start_services || roll_back "services did not start"
wait_for_api || roll_back "the API did not come back within ${HEALTH_WAIT_S}s"

# ── 8. Done ─────────────────────────────────────────────────────────────────────────────────────────────────
maintenance DELETE
write_status "ok" "restore complete"
notify "DB restore complete. The previous database is kept in $SNAP_DIR"
log "Restore complete. Previous database: $SNAP_DIR"
