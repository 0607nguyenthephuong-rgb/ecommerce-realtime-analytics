#!/usr/bin/env bash
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
DATA_DIR="${ECOMMERCE_DATA_DIR:-$ROOT/data}"
PYTHON_BIN="${PYTHON_BIN:-python}"

bash scripts/prepare_first_month_training.sh
bash scripts/setup_recommendation.sh
RECO_ACTIVATE_MODEL=1 RECO_MIN_NDCG_AT_20="${RECO_MIN_NDCG_AT_20:-0.01}" \
  bash scripts/train_first_month_model.sh
first_file="$("$PYTHON_BIN" scripts/prepare_training_month.py --data-dir "$DATA_DIR" --print-first-file)"
"$PYTHON_BIN" -m recommendation.simple_bootstrap \
  --input "$DATA_DIR/training/${first_file%.csv}.jsonl"
