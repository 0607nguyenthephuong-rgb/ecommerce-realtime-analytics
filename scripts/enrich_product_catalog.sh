#!/usr/bin/env bash
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
if [[ $# -lt 1 ]]; then
  echo "usage: $0 CATALOG_CSV [raw|enriched] [enrichment options]" >&2
  exit 2
fi
catalog="$1"
shift
mode="raw"
if [[ "${1:-}" == "raw" || "${1:-}" == "enriched" ]]; then
  mode="$1"
  shift
fi
if [[ "$mode" != "raw" && "$mode" != "enriched" ]]; then
  echo "mode must be raw or enriched" >&2
  exit 2
fi
bash scripts/setup_recommendation.sh
if [[ "$mode" == "raw" ]]; then
  python -m recommendation.semantic.enrich --catalog "$catalog" "$@" --vllm-model ""
else
  python -m recommendation.semantic.enrich --catalog "$catalog" "$@"
fi
mkdir -p recommendation-state/semantic
python -m recommendation.semantic.index --mode "$mode" \
  --snapshot "recommendation-state/semantic/${mode}_neighbors.jsonl"
echo "Set RECO_SEMANTIC_ENABLED=1 and RECO_SEMANTIC_SNAPSHOT to the versioned snapshot path printed above before retraining."
