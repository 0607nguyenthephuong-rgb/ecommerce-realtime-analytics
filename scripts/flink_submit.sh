#!/usr/bin/env bash
# Submit the realtime payment metrics job through the Flink SQL client.
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
COMPOSE=(docker compose --profile recommendation)

for jar in flink-sql-connector-kafka-3.3.0-1.20.jar \
           flink-connector-jdbc-3.4.0-1.20.jar \
           postgresql-42.7.4.jar; do
    if [[ ! -s "deploy/flink/jars/$jar" ]]; then
        echo "ERROR: missing deploy/flink/jars/$jar - run scripts/fetch_jars.sh first" >&2
        exit 1
    fi
done

if ! "${COMPOSE[@]}" ps --status running --services | grep -qx flink-jobmanager; then
    echo "ERROR: flink-jobmanager is not running. Start it with:" >&2
    echo "  docker compose --profile recommendation up -d flink-jobmanager flink-taskmanager" >&2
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
    "${COMPOSE[@]}" exec -T flink-jobmanager \
        ./bin/sql-client.sh -f "/opt/sql/$sql_file"
done
