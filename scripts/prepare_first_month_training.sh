#!/usr/bin/env bash
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
DATA_DIR="${ECOMMERCE_DATA_DIR:-$ROOT/data}"
PYTHON_BIN="${PYTHON_BIN:-python}"
exec "$PYTHON_BIN" scripts/prepare_training_month.py \
  --data-dir "$DATA_DIR" \
  --max-events "${RECO_TRAINING_MAX_EVENTS:-12000}" \
  "$@"
