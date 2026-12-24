#!/usr/bin/env bash
# Browse the MLflow store. Start it when wanted; Ctrl+C stops it. It listens on this machine only (there is no login).
#   On the PC:              http://localhost:5000
#   From another computer:  ssh -L 5000:localhost:5000 -p 2222 compute@<pc-tailnet-name>, then the same address
set -euo pipefail
home="${TRAVELNET_MLFLOW_HOME:-$HOME/services/mlflow}"
exec "$HOME/services/.venv/bin/mlflow" server \
  --backend-store-uri "sqlite:///$home/mlflow.db" \
  --default-artifact-root "$home/mlartifacts" \
  --host 127.0.0.1 --port "${1:-5000}" --workers 1
