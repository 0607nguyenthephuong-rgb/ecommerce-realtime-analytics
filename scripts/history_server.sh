#!/usr/bin/env bash
# Spark History Server for completed streaming batches (event logs in logs/spark-events).
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LOG_DIR="${ECOMMERCE_LOG_DIR:-$ROOT/logs}"
EVENTS="$LOG_DIR/spark-events"
PORT="${ECOMMERCE_HISTORY_PORT:-18080}"
SPARK_HOME="${SPARK_HOME:-/opt/spark}"

mkdir -p "$EVENTS"
export SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=file://$EVENTS -Dspark.history.ui.port=$PORT -Dspark.history.fs.cleaner.enabled=true"

case "${1:-status}" in
    start)  "$SPARK_HOME/sbin/start-history-server.sh" ;;
    stop)   "$SPARK_HOME/sbin/stop-history-server.sh" ;;
    status) curl -s -o /dev/null -w 'history-server http=%{http_code}\n' "http://localhost:$PORT" ;;
    *) echo "usage: $0 {start|stop|status}" >&2; exit 2 ;;
esac
