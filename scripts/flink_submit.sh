#!/usr/bin/env bash
# Submit the realtime payment jobs through the Flink SQL client.
#
#   bash scripts/flink_submit.sh [all|metrics|cep]
#
# A job that is already running is left alone, so running this twice (or
# "scripts/mode.sh demo" twice) does not start duplicates. The SQL files are
# rendered first (scripts/render_flink_sql.py): ECOMMERCE_TOPIC,
# ECOMMERCE_PAYMENTS_TOPIC and ECOMMERCE_POSTGRES_PASSWORD are filled in.
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
COMPOSE=(docker compose --profile recommendation)
PYTHON_BIN="${PYTHON_BIN:-python}"
TOPIC="${ECOMMERCE_TOPIC:-ecommerce.events.replay}"
PAYMENTS_TOPIC="${ECOMMERCE_PAYMENTS_TOPIC:-ecommerce.payments}"
FLINK_URL="http://127.0.0.1:8081"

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

# The Kafka sources fail when their topic is missing, so make sure they exist.
for topic in "$TOPIC" "$PAYMENTS_TOPIC" ecommerce.alerts; do
    docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 \
        --create --if-not-exists --topic "$topic" --partitions 3 --replication-factor 1 >/dev/null
done

job_name() {
    case "$1" in
        rt_payment_metrics.sql) echo ecommerce-rt-payment-metrics ;;
        fraud_cep.sql)          echo ecommerce-fraud-cep ;;
    esac
}

is_running() {
    "$PYTHON_BIN" - "$FLINK_URL" "$1" <<'PY'
import json, sys, urllib.request
try:
    jobs = json.load(urllib.request.urlopen(sys.argv[1] + "/jobs/overview", timeout=5))["jobs"]
except Exception:
    sys.exit(1)
live = ("CREATED", "RUNNING", "RESTARTING", "INITIALIZING", "RECONCILING")
sys.exit(0 if any(j["name"] == sys.argv[2] and j["state"] in live for j in jobs) else 1)
PY
}

for sql_file in "${SQL_FILES[@]}"; do
    name="$(job_name "$sql_file")"
    if is_running "$name"; then
        echo "== $name is already running, not submitting $sql_file again =="
        continue
    fi
    echo "== submitting $sql_file =="
    "$PYTHON_BIN" scripts/render_flink_sql.py "deploy/flink/sql/$sql_file" | \
        "${COMPOSE[@]}" exec -T flink-jobmanager sh -c \
            'cat > /tmp/job.sql && ./bin/sql-client.sh -f /tmp/job.sql'
done
