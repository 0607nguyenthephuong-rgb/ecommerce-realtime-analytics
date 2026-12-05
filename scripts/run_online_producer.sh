#!/usr/bin/env bash
set -euo pipefail

# CSV simulator for the direct online Kafka path. The earliest CSV remains
# reserved for offline training unless explicitly disabled.
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_ROOT"

DATA_DIR="${ECOMMERCE_DATA_DIR:-$PROJECT_ROOT/data}"
TOPIC="${ECOMMERCE_TOPIC:-ecommerce.events.replay}"
BOOTSTRAP="${ECOMMERCE_BOOTSTRAP_SERVERS:-localhost:9092}"
SPEED="${ECOMMERCE_REPLAY_SPEED:-600}"
PYTHON_BIN="${PYTHON_BIN:-python}"

if [[ ! -d "$DATA_DIR" ]]; then
    echo "ERROR: CSV directory not found: $DATA_DIR" >&2
    exit 1
fi

EXTRA_ARGS=()
if [[ "${ECOMMERCE_EXCLUDE_TRAINING_MONTH:-1}" == "1" ]]; then
    training_file="$("$PYTHON_BIN" scripts/prepare_training_month.py --data-dir "$DATA_DIR" --print-first-file)"
    EXTRA_ARGS=(--exclude-file "$training_file")
    echo "Excluded training CSV: $training_file"
fi

exec "$PYTHON_BIN" scripts/replay_csv_to_kafka.py \
    --data-dir "$DATA_DIR" --bootstrap-servers "$BOOTSTRAP" --topic "$TOPIC" \
    --speed "$SPEED" "${EXTRA_ARGS[@]}" "$@"
