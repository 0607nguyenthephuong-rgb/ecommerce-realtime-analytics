#!/usr/bin/env bash
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
if [[ $# -lt 1 ]]; then
  echo "usage: $0 CSV_FILE [--activate]" >&2
  exit 2
fi
SOURCE_CSV="$1"
shift
PYTHON_BIN="${PYTHON_BIN:-python}"
DATA_DIR="${ECOMMERCE_DATA_DIR:-$ROOT/data}"
CSV_STEM="$(basename "$SOURCE_CSV" .csv)"
TRAINING_JSON="$DATA_DIR/training/${CSV_STEM}-retrain.jsonl"
"$PYTHON_BIN" scripts/prepare_training_month.py --data-dir "$DATA_DIR" \
  --input-file "$SOURCE_CSV" --output "$TRAINING_JSON" \
  --max-events "${RECO_TRAINING_MAX_EVENTS:-12000}"
MANIFEST="${TRAINING_JSON%.jsonl}.manifest.json"
readarray -t TIME_VALUES < <("$PYTHON_BIN" - "$MANIFEST" <<'PY'
import json, sys
data=json.load(open(sys.argv[1]))
print(data['replay_from']); print(data['replay_to']); print(data['observed_until'])
PY
)
ARGS=(--dataset-version "retrain-${CSV_STEM}-v1" --input-events "$TRAINING_JSON" \
      --from "${TIME_VALUES[0]}" --to "${TIME_VALUES[1]}" \
      --observed-until "${TIME_VALUES[2]}")
if [[ "${1:-}" == "--activate" ]]; then
  ARGS+=(--activate --min-ndcg-at-20 "${RECO_MIN_NDCG_AT_20:-0.0}")
fi
exec "$PYTHON_BIN" scripts/train_recommendation_model.py "${ARGS[@]}"
