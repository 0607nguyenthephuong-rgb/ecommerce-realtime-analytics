#!/usr/bin/env bash
# Compact small files and drop stale versions of the Delta tables.
#
#   bash scripts/compact.sh                # keep 7 days (168 h) of history
#   bash scripts/compact.sh 336            # keep 14 days
#
# Less than 168 hours is refused: Gold reads Silver's change feed, and if Gold is
# stopped for longer than the retention, the files it still needs are deleted.
# The incremental recommendation refresh needs the same history: it reads
# Silver's change feed since the last published version.
# To accept that risk (short demos only):
#   ECOMMERCE_ALLOW_SHORT_RETENTION=1 bash scripts/compact.sh 48
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
LAKEHOUSE="${ECOMMERCE_LAKEHOUSE_ROOT:-$ROOT/lakehouse}"
RETENTION="${1:-168}"

export PYSPARK_PYTHON="${PYSPARK_PYTHON:-python3}"
export PYSPARK_DRIVER_PYTHON="${PYSPARK_DRIVER_PYTHON:-$PYSPARK_PYTHON}"

EXTRA_ARGS=()
if [[ "${ECOMMERCE_ALLOW_SHORT_RETENTION:-0}" == "1" ]]; then
    EXTRA_ARGS=(--allow-short-retention)
fi

exec spark-submit \
    --packages io.delta:delta-spark_2.12:3.3.2 \
    "$ROOT/scripts/compact_job.py" \
    --lakehouse "$LAKEHOUSE" \
    --retention-hours "$RETENTION" \
    "${EXTRA_ARGS[@]}"
