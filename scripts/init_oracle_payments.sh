#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_ROOT"

PYTHON_BIN="${PYTHON_BIN:-python}"

if ! "$PYTHON_BIN" -c 'import oracledb' >/dev/null 2>&1; then
    echo "ERROR: $PYTHON_BIN cannot import oracledb. Activate the project virtualenv" >&2
    echo "       (source .venv/bin/activate) or set PYTHON_BIN." >&2
    exit 1
fi

docker compose up -d oracle

# First startup of Oracle Database Free creates the database files and can
# take longer than five minutes on slower disks, so wait up to ten minutes.
for attempt in {1..120}; do
    if [[ "$(docker inspect -f '{{.State.Health.Status}}' ecommerce-oracle)" == "healthy" ]]; then
        exec "$PYTHON_BIN" -c 'from ingestion.oracle_payments import initialize_schema; initialize_schema()'
    fi
    sleep 5
done

echo "ERROR: Oracle did not become healthy within 10 minutes" >&2
exit 1
