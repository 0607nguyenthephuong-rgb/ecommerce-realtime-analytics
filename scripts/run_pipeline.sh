#!/usr/bin/env bash
set -Eeuo pipefail

# =====================================================
# Project configuration
# =====================================================
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_ROOT"

BRONZE_SCRIPT="$PROJECT_ROOT/streaming/bronze_ingestion.py"
SILVER_SCRIPT="$PROJECT_ROOT/streaming/silver_ingestion.py"
GOLD_SCRIPT="$PROJECT_ROOT/streaming/gold_ingestion.py"

LOG_DIR="${ECOMMERCE_LOG_DIR:-$PROJECT_ROOT/logs}"
LAKEHOUSE_ROOT="${ECOMMERCE_LAKEHOUSE_ROOT:-$PROJECT_ROOT/lakehouse}"
TOPIC="${ECOMMERCE_TOPIC:-ecommerce.events.replay}"
PAYMENTS_TOPIC="${ECOMMERCE_PAYMENTS_TOPIC:-ecommerce.payments}"
BOOTSTRAP="${ECOMMERCE_BOOTSTRAP_SERVERS:-localhost:9092}"
BRONZE_TRIGGER_SECONDS="${ECOMMERCE_BRONZE_TRIGGER_SECONDS:-10}"
SILVER_TRIGGER_SECONDS="${ECOMMERCE_SILVER_TRIGGER_SECONDS:-20}"
GOLD_TRIGGER_SECONDS="${ECOMMERCE_GOLD_TRIGGER_SECONDS:-30}"
PYTHON_BIN="${PYTHON_BIN:-python}"
SPARK_MASTER="${ECOMMERCE_SPARK_MASTER:-local[1]}"
SPARK_DRIVER_MEMORY="${ECOMMERCE_SPARK_DRIVER_MEMORY:-1g}"
# The legacy Oracle path is kept available, but the default online path can
# publish client events directly to Kafka.  Set by run_online_pipeline.sh.
DIRECT_KAFKA="${ECOMMERCE_DIRECT_KAFKA:-0}"

# Bronze writes Parquet by default; setting ECOMMERCE_BRONZE_FORMAT=delta
# switches the raw layer to Delta and needs the Delta package on the classpath.
BRONZE_PACKAGES="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8"
BRONZE_CONF=()
if [[ "${ECOMMERCE_BRONZE_FORMAT:-parquet}" == "delta" ]]; then
    BRONZE_PACKAGES="$BRONZE_PACKAGES,io.delta:delta-spark_2.12:3.3.2"
    BRONZE_CONF=(
        --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension
        --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog
    )
fi

# =====================================================
# Validate environment
# =====================================================

for filename in "$BRONZE_SCRIPT" "$SILVER_SCRIPT" "$GOLD_SCRIPT"; do
    if [[ ! -f "$filename" ]]; then
        echo "ERROR: Missing file: $filename"
        exit 1
    fi
done

if ! command -v spark-submit >/dev/null; then
    echo "ERROR: spark-submit not found"
    exit 1
fi

if [[ "$TOPIC" == "$PAYMENTS_TOPIC" ]]; then
    echo "ERROR: Analytics and payments topics must be different" >&2
    exit 1
fi

docker compose up -d kafka
if [[ "$DIRECT_KAFKA" != "1" ]]; then
    bash scripts/init_oracle_payments.sh
fi

TOPICS=("$TOPIC")
if [[ "$DIRECT_KAFKA" != "1" ]]; then
    TOPICS+=("$PAYMENTS_TOPIC")
fi
for topic in "${TOPICS[@]}"; do
    docker exec kafka /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server kafka:19092 --create --if-not-exists \
        --topic "$topic" --partitions 3 --replication-factor 1
done

mkdir -p \
    "$LOG_DIR" \
    "$LOG_DIR/spark-events" \
    "$LAKEHOUSE_ROOT/bronze/ecommerce_events"

BRONZE_PID=""
SILVER_PID=""
GOLD_PID=""
ORACLE_OUTBOX_PID=""

# =====================================================
# Graceful shutdown
# =====================================================

stop_jobs() {
    trap - EXIT INT TERM

    echo
    if [[ "$DIRECT_KAFKA" == "1" ]]; then
        echo "Stopping Bronze, Silver and Gold..."
    else
        echo "Stopping Oracle outbox, Bronze, Silver and Gold..."
    fi

    for pid in "$BRONZE_PID" "$SILVER_PID" "$GOLD_PID" "$ORACLE_OUTBOX_PID"; do
        if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
            kill -TERM "$pid" 2>/dev/null || true
        fi
    done

    for pid in "$BRONZE_PID" "$SILVER_PID" "$GOLD_PID" "$ORACLE_OUTBOX_PID"; do
        if [[ -n "$pid" ]]; then
            wait "$pid" 2>/dev/null || true
        fi
    done
}

trap stop_jobs EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# =====================================================
# Job 1: Kafka -> Bronze
# =====================================================

echo "Starting Bronze Streaming..."

spark-submit \
    --master "$SPARK_MASTER" \
    --driver-memory "$SPARK_DRIVER_MEMORY" \
    --conf spark.eventLog.enabled=true \
    --conf spark.eventLog.dir="file://$LOG_DIR/spark-events" \
    --packages "$BRONZE_PACKAGES" \
    "${BRONZE_CONF[@]}" \
    "$BRONZE_SCRIPT" \
    --bootstrap-servers "$BOOTSTRAP" \
    --topic "$TOPIC" \
    --trigger-seconds "$BRONZE_TRIGGER_SECONDS" \
    --max-offsets-per-trigger 50000 \
    > "$LOG_DIR/bronze.log" 2>&1 &

BRONZE_PID=$!

# =====================================================
# Job 2: Bronze -> Silver
# =====================================================

echo "Starting Silver Streaming..."

spark-submit \
    --master "$SPARK_MASTER" \
    --driver-memory "$SPARK_DRIVER_MEMORY" \
    --conf spark.eventLog.enabled=true \
    --conf spark.eventLog.dir="file://$LOG_DIR/spark-events" \
    --packages io.delta:delta-spark_2.12:3.3.2 \
    "$SILVER_SCRIPT" \
    --trigger-seconds "$SILVER_TRIGGER_SECONDS" \
    --max-files-per-trigger 24 \
    > "$LOG_DIR/silver.log" 2>&1 &

SILVER_PID=$!

# =====================================================
# Job 3: Silver Delta -> Gold Delta
# =====================================================

echo "Starting Gold Streaming..."

spark-submit \
    --master "$SPARK_MASTER" \
    --driver-memory "$SPARK_DRIVER_MEMORY" \
    --conf spark.eventLog.enabled=true \
    --conf spark.eventLog.dir="file://$LOG_DIR/spark-events" \
    --packages io.delta:delta-spark_2.12:3.3.2 \
    "$GOLD_SCRIPT" \
    --trigger-seconds "$GOLD_TRIGGER_SECONDS" \
    > "$LOG_DIR/gold.log" 2>&1 &

GOLD_PID=$!

if [[ "$DIRECT_KAFKA" != "1" ]]; then
    # =====================================================
    # Committed Oracle outbox relay (legacy payments path)
    # =====================================================
    echo "Starting Oracle Outbox Relay..."
    "$PYTHON_BIN" -m producer.oracle_producer \
        --bootstrap-servers "$BOOTSTRAP" \
        --batch-size "${ECOMMERCE_OUTBOX_BATCH_SIZE:-5000}" \
        > "$LOG_DIR/oracle_outbox.log" 2>&1 &
    ORACLE_OUTBOX_PID=$!
fi

echo
echo "========================================="
echo "ECOMMERCE STREAMING PIPELINE RUNNING"
echo "========================================="
echo "Bronze PID: $BRONZE_PID"
echo "Silver PID: $SILVER_PID"
echo "Gold PID: $GOLD_PID"
if [[ "$DIRECT_KAFKA" == "1" ]]; then
    echo "Input: direct Kafka events (Oracle is not started)"
else
    echo "Oracle Outbox PID: $ORACLE_OUTBOX_PID"
fi
echo
echo "Bronze log: $LOG_DIR/bronze.log"
echo "Silver log: $LOG_DIR/silver.log"
echo "Gold log: $LOG_DIR/gold.log"
if [[ "$DIRECT_KAFKA" != "1" ]]; then
    echo "Oracle outbox log: $LOG_DIR/oracle_outbox.log"
fi
echo
echo "Press Ctrl+C to stop all jobs."
echo "========================================="

# If any job exits, stop the remaining jobs.
PIPELINE_PIDS=("$BRONZE_PID" "$SILVER_PID" "$GOLD_PID")
if [[ -n "$ORACLE_OUTBOX_PID" ]]; then
    PIPELINE_PIDS+=("$ORACLE_OUTBOX_PID")
fi
set +e
wait -n "${PIPELINE_PIDS[@]}"
STATUS=$?
set -e

echo "A pipeline process exited (status $STATUS)."
exit "$STATUS"
