#!/usr/bin/env bash
# Fast reset of this project's Oracle tables using TRUNCATE.
#
# scripts/reset_oracle.sh deletes row by row, which is fine for small tables but
# takes minutes (and a large rollback segment) once payment_outbox holds
# millions of rows. TRUNCATE is O(1) and keeps the schema in place.
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

running="$(pgrep -af 'producer[.]oracle_producer|producer[.]producer|streaming/(bronze|silver|gold)_ingestion[.]py' || true)"
if [[ -n "$running" ]]; then
    echo "ERROR: stop the producer and pipeline before resetting Oracle:" >&2
    echo "$running" >&2
    exit 1
fi

docker exec -i ecommerce-oracle sqlplus -S \
    "ecommerce/${ORACLE_APP_PASSWORD:-EcommerceDev123}@//localhost:1521/FREEPDB1" <<'SQL'
SET HEADING OFF
SET FEEDBACK OFF
TRUNCATE TABLE payment_outbox;
TRUNCATE TABLE payment_transactions;
TRUNCATE TABLE payment_orders;
TRUNCATE TABLE payment_catalog;
TRUNCATE TABLE payment_ingested_events CASCADE;
SELECT 'ingested=' || COUNT(*) FROM payment_ingested_events;
SELECT 'outbox=' || COUNT(*) FROM payment_outbox;
EXIT
SQL
