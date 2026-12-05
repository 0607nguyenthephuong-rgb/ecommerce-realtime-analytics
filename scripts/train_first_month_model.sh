#!/usr/bin/env bash
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
PYTHON_BIN="${PYTHON_BIN:-python}"
DATA_DIR="${ECOMMERCE_DATA_DIR:-$ROOT/data}"
FIRST_FILE="$("$PYTHON_BIN" scripts/prepare_training_month.py --data-dir "$DATA_DIR" --print-first-file)"
DEFAULT_TRAINING_JSON="$DATA_DIR/training/${FIRST_FILE%.csv}.jsonl"
TRAINING_JSON="${RECO_TRAINING_INPUT:-$DEFAULT_TRAINING_JSON}"
# Create the offline input if it has not been created by the setup step.
if [[ ! -s "$TRAINING_JSON" ]]; then
  "$PYTHON_BIN" scripts/prepare_training_month.py --data-dir "$DATA_DIR" --output "$TRAINING_JSON"
fi
MANIFEST="${TRAINING_JSON%.jsonl}.manifest.json"
readarray -t TIME_VALUES < <("$PYTHON_BIN" - "$MANIFEST" <<'PY'
import json, sys
data=json.load(open(sys.argv[1]))
print(data['replay_from']); print(data['replay_to']); print(data['observed_until'])
PY
)
DATASET_VERSION="${RECO_DATASET_VERSION:-first-month-v1}"
ARGS=(--dataset-version "$DATASET_VERSION" --input-events "$TRAINING_JSON" \
      --from "${TIME_VALUES[0]}" --to "${TIME_VALUES[1]}" \
      --observed-until "${TIME_VALUES[2]}")
if [[ "${RECO_ACTIVATE_MODEL:-0}" == "1" ]]; then
  ARGS+=(--activate --min-ndcg-at-20 "${RECO_MIN_NDCG_AT_20:-0.0}")
fi
exec "$PYTHON_BIN" scripts/train_recommendation_model.py "${ARGS[@]}" "$@"
