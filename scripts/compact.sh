#!/usr/bin/env bash
# Compact small files and drop stale versions of the Delta tables.
#
#   bash scripts/compact.sh                # keep 7 days of history
#   bash scripts/compact.sh 48             # keep 48 hours (demo uploads)
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
LAKEHOUSE="${ECOMMERCE_LAKEHOUSE_ROOT:-$ROOT/lakehouse}"
RETENTION="${1:-168}"

export PYSPARK_PYTHON="${PYSPARK_PYTHON:-python3}"
export PYSPARK_DRIVER_PYTHON="${PYSPARK_DRIVER_PYTHON:-$PYSPARK_PYTHON}"

exec spark-submit \
    --packages io.delta:delta-spark_2.12:3.3.2 \
    "$ROOT/scripts/compact_job.py" \
    --lakehouse "$LAKEHOUSE" \
    --retention-hours "$RETENTION"
