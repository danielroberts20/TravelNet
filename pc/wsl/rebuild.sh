#!/bin/bash
# Rebuild and restart the Ollama wrapper after its code changes (run.sh no longer rebuilds on every boot).
set -eu
cd "${SERVICES_DIR:-$HOME/services}/ollama"
docker compose build
docker compose up -d
