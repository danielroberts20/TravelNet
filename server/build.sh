#!/bin/bash
# Rebuild and recreate the TravelNet stack (API, Dashboard, nginx).
#
#   ./build.sh                    build the Dashboard frontend, then rebuild and recreate
#   ./build.sh --no-cache         the same, with docker compose build --no-cache
#   ./build.sh --skip-frontend    backend-only: keep the current Dashboard bundle
#
# The Dashboard container serves the host checkout's static/dist (the checkout is bind-mounted over /app,
# hiding the bundle built inside the image), so the frontend must be built on the host. It is built first,
# before anything is stopped: if it fails, the script stops here and the running stack is left untouched.
# The Dashboard checkout is ../../Dashboard from here, the same path docker-compose.yml builds it from.

set -euo pipefail

CACHE_FLAG=""
SKIP_FRONTEND=0
for arg in "$@"; do
  case "$arg" in
    --no-cache)      CACHE_FLAG="--no-cache" ;;
    --skip-frontend) SKIP_FRONTEND=1 ;;
    *) echo "build.sh: unknown option: $arg" >&2; exit 2 ;;
  esac
done

cd /home/dan/services/TravelNet/server

if [[ "$SKIP_FRONTEND" -eq 0 ]]; then
  echo "Building Dashboard frontend..."
  if ! (cd ../../Dashboard && /usr/bin/npm run build); then
    echo "build.sh: the Dashboard frontend build failed; nothing was stopped or rebuilt." >&2
    echo "build.sh: fix it, or run ./build.sh --skip-frontend to rebuild with the current bundle." >&2
    exit 1
  fi
else
  echo "Skipping the Dashboard frontend build (--skip-frontend)."
fi

sudo docker stop travelnet travelnet-dashboard travelnet-nginx || true
docker rm travelnet travelnet-dashboard travelnet-nginx || true
docker compose build $CACHE_FLAG
docker compose up -d
