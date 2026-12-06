#!/usr/bin/env bash
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
# run_producer.sh already excludes the training month by default. This wrapper
# forces it on even when ECOMMERCE_EXCLUDE_TRAINING_MONTH=0 is set in the
# environment, so the month used for training can never be streamed by mistake.
export ECOMMERCE_EXCLUDE_TRAINING_MONTH=1
exec bash scripts/run_producer.sh "$@"
