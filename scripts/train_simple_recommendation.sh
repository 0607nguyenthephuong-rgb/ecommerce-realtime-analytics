#!/usr/bin/env bash
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
DATA_DIR="${ECOMMERCE_DATA_DIR:-$ROOT/data}"
PYTHON_BIN="${PYTHON_BIN:-python}"

# Fail early, before the slow steps, if the serving database is not reachable.
if ! "$PYTHON_BIN" -c 'import psycopg; from recommendation.config import postgres_dsn; psycopg.connect(postgres_dsn(), connect_timeout=5).close()' 2>/dev/null; then
  echo "ERROR: PostgreSQL is not reachable. Start it with: docker compose up -d postgres kafka" >&2
  exit 1
fi

bash scripts/prepare_first_month_training.sh
bash scripts/setup_recommendation.sh
RECO_ACTIVATE_MODEL=1 RECO_MIN_NDCG_AT_20="${RECO_MIN_NDCG_AT_20:-0.01}" \
  bash scripts/train_first_month_model.sh
first_file="$("$PYTHON_BIN" scripts/prepare_training_month.py --data-dir "$DATA_DIR" --print-first-file)"
"$PYTHON_BIN" -m recommendation.simple_bootstrap \
  --input "$DATA_DIR/training/${first_file%.csv}.jsonl"
