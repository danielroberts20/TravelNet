#!/bin/bash
# Boot script for the GPU PC's WSL. Run by the Windows logon task "Start WSL" after the automatic logon:
#   wsl.exe -e bash -c "/home/compute/services/run.sh; tail -f /dev/null"   (pc/README.md, step 3)
#
# Asks TravelNet whether it just woke the PC. A recent wake: write the marker the power guard reads and start the
# compute services. Anything else (power button, power restored, an update restart): log Windows off so a person can
# sign in; the power guard turns the PC off after its grace period if nobody does.
#
# Settings come from ~/.env_vars: TRAVELNET_URL (e.g. http://<pi-lan-address>:8000) and TRAVELNET_COMPUTE_TOKEN
# (COMPUTE_API_TOKEN; TRAVELNET_API_KEY is still accepted during the switch-over).
# RUN_SH_DRY_RUN=1 prints the decision instead of acting (used by the tests).

set -u

ENV_FILE="${ENV_FILE:-$HOME/.env_vars}"
# shellcheck disable=SC1090
[ -f "$ENV_FILE" ] && source "$ENV_FILE"
TOKEN="${TRAVELNET_COMPUTE_TOKEN:-${TRAVELNET_API_KEY:-}}"
URL="${TRAVELNET_URL:-}"
SERVICES_DIR="${SERVICES_DIR:-$HOME/services}"
MARKER_DIR="${MARKER_DIR:-/mnt/c/ProgramData/TravelNet/wake}"
SHUTDOWN_EXE="${SHUTDOWN_EXE:-/mnt/c/Windows/System32/shutdown.exe}"
WAIT_LIMIT="${WAIT_LIMIT:-300}"   # seconds to wait for Docker and the network
DRY="${RUN_SH_DRY_RUN:-0}"

act() { if [ "$DRY" = 1 ]; then echo "DRY: $*"; else "$@"; fi; }

display() {   # non-fatal: the home status display, via TravelNet
  [ -n "$URL" ] && [ -n "$TOKEN" ] || return 0
  curl -s --max-time 5 -X POST "$URL/metadata/display/pc" -H "Authorization: Bearer $TOKEN" \
    -H "Content-Type: application/json" -d "{\"state\":\"$1\"}" >/dev/null 2>&1 || true
}

log_off() {
  echo "Not a TravelNet wake ($1): logging off."
  display clear
  act "$SHUTDOWN_EXE" /l
  exit 0
}

wait_for() {  # wait_for <description> <command...>
  local what="$1"; shift
  local waited=0
  until "$@" >/dev/null 2>&1; do
    sleep 2; waited=$((waited + 2))
    if [ "$waited" -ge "$WAIT_LIMIT" ]; then echo "Gave up waiting for $what."; return 1; fi
  done
}

wait_for Docker docker info
wait_for network ping -c 1 1.1.1.1
display checking

[ -n "$URL" ] && [ -n "$TOKEN" ] || log_off "TRAVELNET_URL or the token is not set"
REPLY_JSON=$(curl -s --max-time 15 -H "Authorization: Bearer $TOKEN" "$URL/compute/last-wol") || REPLY_JSON=""
LAST_WOL=$(printf '%s' "$REPLY_JSON" | jq -r '.timestamp // empty' 2>/dev/null)
WINDOW=$(printf '%s' "$REPLY_JSON" | jq -r '.window_seconds // empty' 2>/dev/null)
WINDOW="${WINDOW:-600}"

[ -n "$LAST_WOL" ] || log_off "TravelNet unreachable or no wake recorded"
LAST_WOL_TS=$(date -d "$LAST_WOL" +%s 2>/dev/null) || log_off "bad timestamp '$LAST_WOL'"
AGE=$(( $(date +%s) - LAST_WOL_TS ))
[ "$AGE" -le "$WINDOW" ] || log_off "last wake was ${AGE}s ago (window ${WINDOW}s)"

echo "TravelNet wake ${AGE}s ago: starting the compute services."
if [ "$DRY" = 1 ]; then
  echo "DRY: marker $MARKER_DIR/wake.json"
else
  mkdir -p "$MARKER_DIR" 2>/dev/null
  printf '{"woken_at": "%s", "last_wol": "%s"}\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$LAST_WOL" > "$MARKER_DIR/wake.json" \
    || echo "Could not write the wake marker (the power guard will treat this as a non-wake boot)."
fi
display remote

# Ollama (the GPU containers). No rebuild here: run rebuild.sh after changing the wrapper.
act docker compose --project-directory "$SERVICES_DIR/ollama" up -d
# MLflow needs nothing at boot: jobs write its store directly (mlflow_runs.py), and mlflow-ui.sh browses it.
echo "Done."
