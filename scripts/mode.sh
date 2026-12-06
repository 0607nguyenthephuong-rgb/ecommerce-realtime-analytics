#!/usr/bin/env bash
# Switch between the two RAM modes on a 11 GB WSL host.
#
#   backfill : Spark lakehouse on, Flink/Grafana/Kafdrop off (~7.6 GB)
#   demo     : Spark off, Flink/Grafana/Kafdrop on (~7.2 GB)
#   status   : what is running right now
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
FLINK_COMPOSE="deploy/flink/docker-compose.flink.yml"
JARS=(
    flink-sql-connector-kafka-3.3.0-1.20.jar
    flink-connector-jdbc-3.4.0-1.20.jar
    postgresql-42.7.4.jar
)
PYTHON_BIN="${PYTHON_BIN:-python}"

preflight() {
    if ! "$PYTHON_BIN" -c 'import oracledb' >/dev/null 2>&1; then
        echo "ERROR: $PYTHON_BIN cannot import oracledb." >&2
        echo "Activate the project virtualenv (source .venv/bin/activate) or set PYTHON_BIN=/path/to/python" >&2
        exit 1
    fi
    local network="${ECOMMERCE_DOCKER_NETWORK:-${ECOMMERCE_COMPOSE_PROJECT:-ecommerce-realtime-analytics}_default}"
    if ! docker network inspect "$network" >/dev/null 2>&1; then
        echo "ERROR: network $network not found." >&2
        echo "Start the main stack first: docker compose up -d postgres kafka oracle" >&2
        exit 1
    fi
    local missing=0
    for jar in "${JARS[@]}"; do
        if [[ ! -s "deploy/flink/jars/$jar" ]]; then
            echo "MISSING deploy/flink/jars/$jar" >&2
            missing=1
        fi
    done
    if (( missing )); then
        echo "Run: bash scripts/fetch_jars.sh" >&2
        echo "(a missing JAR makes Docker mount an empty directory over /opt/flink/lib)" >&2
        exit 1
    fi
    if [[ ! -s flink-recommendation/target/flink-recommendation-1.0.0.jar ]]; then
        echo "MISSING Flink recommendation JAR; run: bash scripts/run_recommendation.sh build" >&2
        exit 1
    fi
}

case "${1:-status}" in
    backfill)
        echo "== backfill mode: Flink/Grafana/Kafdrop OFF, Spark ON =="
        pkill -f "producer.oracle_producer" || true
        docker compose --profile recommendation stop flink-jobmanager flink-taskmanager
        docker compose -f "$FLINK_COMPOSE" stop grafana kafdrop
        docker compose up -d postgres kafka
        free -h | head -2
        echo
        echo "Next, terminal 1: bash scripts/run_pipeline.sh"
        echo "      terminal 2: ECOMMERCE_DATA_DIR=data/clean bash scripts/run_producer.sh \\"
        echo "                    --max-events 1000000 --speed 100000 --decline-rate 0.05"
        ;;
    demo)
        echo "== demo mode: Spark OFF, Flink/Grafana/Kafdrop ON =="
        pkill -f 'scripts/run_pipeline.sh' || true
        sleep 5
        preflight
        docker compose up -d postgres kafka
        docker compose --profile recommendation up -d flink-jobmanager flink-taskmanager
        docker compose -f "$FLINK_COMPOSE" up -d grafana kafdrop
        # The image runs as uid 9999 while the named volume is created by root.
        docker compose --profile recommendation run --rm --user root --entrypoint chown \
            flink-jobmanager -R flink:flink /opt/flink/state
        bash scripts/init_rt_tables.sh
        bash scripts/flink_submit.sh
        # The relay must keep running: it is what publishes the generated
        # demo traffic from Oracle to Kafka. Only the Spark jobs are stopped.
        setsid nohup "$PYTHON_BIN" -m producer.oracle_producer \
            --bootstrap-servers localhost:9092 \
            --batch-size "${ECOMMERCE_OUTBOX_BATCH_SIZE:-5000}" \
            > logs/oracle_outbox.log 2>&1 < /dev/null &
        echo
        echo "Grafana   http://localhost:3000   (user admin, password GRAFANA_ADMIN_PASSWORD, default admin)"
        echo "Flink UI  http://localhost:8081"
        echo "Kafdrop   http://localhost:9000"
        echo
        echo "Traffic: python scripts/gen_demo_traffic.py --rate 5 --decline-pct 20 --card-testing-every 60"
        ;;
    status)
        free -h | head -3
        echo
        docker ps --format 'table {{.Names}}\t{{.Status}}'
        echo
        pgrep -af 'run_pipeline|_ingestion|oracle_producer|producer.producer' | cut -c1-90 || true
        ;;
    *)
        echo "usage: $0 {backfill|demo|status}" >&2
        exit 2
        ;;
esac
