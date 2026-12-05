#!/usr/bin/env bash
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
mkdir -p logs
python -m recommendation.benchmark --user-id "${1:?usage: $0 USER_ID [REQUESTS]}" \
  --requests "${2:-100}" --output logs/reco_benchmark.json
