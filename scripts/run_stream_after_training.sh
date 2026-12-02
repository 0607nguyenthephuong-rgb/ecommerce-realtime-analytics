#!/usr/bin/env bash
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export ECOMMERCE_EXCLUDE_TRAINING_MONTH=1
exec bash scripts/run_producer.sh "$@"
