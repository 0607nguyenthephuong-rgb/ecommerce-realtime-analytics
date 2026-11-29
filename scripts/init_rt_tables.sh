#!/usr/bin/env bash
# Create the realtime serving tables in the Postgres container of the main stack.
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

# The serving database must be up before psql is called.
docker compose up -d postgres

for _ in $(seq 1 30); do
    if docker exec ecommerce-postgres pg_isready -U ecommerce -d ecommerce >/dev/null 2>&1; then
        break
    fi
    sleep 2
done

if ! docker exec ecommerce-postgres pg_isready -U ecommerce -d ecommerce >/dev/null 2>&1; then
    echo "ERROR: postgres did not become ready" >&2
    exit 1
fi

docker exec -i ecommerce-postgres psql -U ecommerce -d ecommerce -v ON_ERROR_STOP=1 \
    < deploy/postgres/init/01_rt_tables.sql

docker exec ecommerce-postgres psql -U ecommerce -d ecommerce -c '\d rt_payment_minute'
