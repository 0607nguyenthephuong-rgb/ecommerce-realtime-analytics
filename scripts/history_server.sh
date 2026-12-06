#!/usr/bin/env bash
# Spark History Server for completed streaming batches (event logs in logs/spark-events).
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LOG_DIR="${ECOMMERCE_LOG_DIR:-$ROOT/logs}"
EVENTS="$LOG_DIR/spark-events"
PORT="${ECOMMERCE_HISTORY_PORT:-18080}"
# Standalone Spark in /opt/spark if present, otherwise the pyspark package in
# the active Python environment (it ships sbin/start-history-server.sh).
if [[ -z "${SPARK_HOME:-}" ]]; then
    if [[ -d /opt/spark ]]; then
        SPARK_HOME=/opt/spark
    else
        SPARK_HOME="$("${PYTHON_BIN:-python}" -c 'import pyspark, os; print(os.path.dirname(pyspark.__file__))' 2>/dev/null || true)"
    fi
fi
if [[ -z "$SPARK_HOME" || ! -x "$SPARK_HOME/sbin/start-history-server.sh" ]]; then
    echo "ERROR: Spark not found. Set SPARK_HOME or activate the virtualenv with pyspark." >&2
    exit 1
fi

mkdir -p "$EVENTS"
export SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=file://$EVENTS -Dspark.history.ui.port=$PORT -Dspark.history.fs.cleaner.enabled=true"

case "${1:-status}" in
    start)  "$SPARK_HOME/sbin/start-history-server.sh" ;;
    stop)   "$SPARK_HOME/sbin/stop-history-server.sh" ;;
    status) curl -s -o /dev/null -w 'history-server http=%{http_code}\n' "http://localhost:$PORT" ;;
    *) echo "usage: $0 {start|stop|status}" >&2; exit 2 ;;
esac
