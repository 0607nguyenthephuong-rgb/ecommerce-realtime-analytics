#!/usr/bin/env bash
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
if [[ $# -lt 3 ]]; then
  cat >&2 <<'USAGE'
usage: monthly_recommendation_refresh.sh AS_OF_UTC SOURCE_FRONTIER_UTC COMPLETED_CSV [--activate-model]

  AS_OF_UTC          new data cutoff, ISO time with timezone, e.g. 2019-12-01T00:00:00+00:00
  SOURCE_FRONTIER    time up to which Silver is verified complete (must be >= AS_OF_UTC)
  COMPLETED_CSV      the finished month's CSV, used to retrain the model
  --activate-model   switch serving to the retrained model when it passes the NDCG gate

Needs a previously published bundle (run a backfill + materialize first).
USAGE
  exit 2
fi
AS_OF="$1"
FRONTIER="$2"
COMPLETED_CSV="$3"
ACTIVATE="${4:-}"
PYTHON_BIN="${PYTHON_BIN:-python}"
REFRESH_OUTPUT="$("$PYTHON_BIN" -m recommendation.cli refresh --as-of "$AS_OF" --source-frontier "$FRONTIER")"
printf '%s\n' "$REFRESH_OUTPUT"
BUNDLE_ID="$(printf '%s\n' "$REFRESH_OUTPUT" | tail -n 1 | "$PYTHON_BIN" -c 'import json,sys; print(json.load(sys.stdin)["run_id"])')"
INDEX_OUTPUT="$("$PYTHON_BIN" -m recommendation.cli build-index --as-of "$AS_OF" --bundle-version "$BUNDLE_ID")"
printf '%s\n' "$INDEX_OUTPUT"
INDEX_ID="$(printf '%s\n' "$INDEX_OUTPUT" | tail -n 1 | "$PYTHON_BIN" -c 'import json,sys; print(json.load(sys.stdin)["index_version"])')"
"$PYTHON_BIN" -m recommendation.cli materialize --bundle-version "$BUNDLE_ID" --index-version "$INDEX_ID"
if [[ "$ACTIVATE" == "--activate-model" ]]; then
  exec bash scripts/retrain_recommendation_month.sh "$COMPLETED_CSV" --activate
fi
exec bash scripts/retrain_recommendation_month.sh "$COMPLETED_CSV"
