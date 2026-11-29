#!/usr/bin/env bash
# Submit the realtime payment metrics job through the Flink SQL client.
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE="$ROOT/deploy/flink/docker-compose.flink.yml"
cd "$ROOT"

for jar in flink-sql-connector-kafka-3.3.0-1.20.jar \
           flink-connector-jdbc-3.4.0-1.20.jar \
           postgresql-42.7.4.jar; do
    if [[ ! -s "deploy/flink/jars/$jar" ]]; then
        echo "ERROR: missing deploy/flink/jars/$jar - run scripts/fetch_jars.sh first" >&2
        exit 1
    fi
done

DOCKER_NETWORK="${ECOMMERCE_DOCKER_NETWORK:-${ECOMMERCE_COMPOSE_PROJECT:-ecommerce}_default}"
if ! docker network inspect "$DOCKER_NETWORK" >/dev/null 2>&1; then
    echo "ERROR: network $DOCKER_NETWORK not found." >&2
    echo "Start the main stack first: docker compose up -d postgres kafka oracle" >&2
    exit 1
fi

if ! docker compose -f "$COMPOSE" ps --status running --services | grep -qx flink-jobmanager; then
    echo "ERROR: flink-jobmanager is not running. Start it with:" >&2
    echo "  docker compose -f deploy/flink/docker-compose.flink.yml up -d" >&2
    exit 1
fi

case "${1:-all}" in
    all)     SQL_FILES=(rt_payment_metrics.sql fraud_cep.sql) ;;
    metrics) SQL_FILES=(rt_payment_metrics.sql) ;;
    cep)     SQL_FILES=(fraud_cep.sql) ;;
    *) echo "usage: $0 [all|metrics|cep]" >&2; exit 2 ;;
esac

for sql_file in "${SQL_FILES[@]}"; do
    echo "== submitting $sql_file =="
    docker compose -f "$COMPOSE" exec -T flink-jobmanager \
        ./bin/sql-client.sh -f "/opt/sql/$sql_file"
done
