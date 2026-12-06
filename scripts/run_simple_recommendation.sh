#!/usr/bin/env bash
set -Eeuo pipefail

# One-process serving mode: Kafka audit + PostgreSQL session state + FastAPI.
# It intentionally does not start Spark, Flink, Oracle, or the projection consumer.
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
STATE="$ROOT/recommendation-state"
mkdir -p "$STATE" "$ROOT/logs"

if [[ "${1:-start}" == "stop" ]]; then
    for role in simple-api simple-worker; do
        if [[ -s "$STATE/$role.pid" ]]; then
            pid="$(cat "$STATE/$role.pid")"
            kill "$pid" 2>/dev/null || true
            rm -f "$STATE/$role.pid"
        fi
    done
    echo "Simple recommendation API and worker stopped."
    exit 0
fi
if [[ "${1:-start}" != "start" ]]; then
    echo "usage: $0 [start|stop]" >&2
    exit 2
fi

docker compose up -d kafka postgres
bash scripts/setup_recommendation.sh

PYTHON_BIN="${PYTHON_BIN:-python}"
PORT="${RECO_API_PORT:-8000}"

alive() { [[ -s "$1" ]] && kill -0 "$(cat "$1")" 2>/dev/null; }

if alive "$STATE/api.pid"; then
    echo "ERROR: advanced recommendation API is already running (PID $(cat "$STATE/api.pid"))." >&2
    echo "Stop it first: bash scripts/run_recommendation.sh stop-online" >&2
    exit 1
fi

# Start whatever is not running yet, so a half-started state is repaired.
if ! alive "$STATE/simple-worker.pid"; then
    rm -f "$STATE/simple-worker.pid"
    nohup "$PYTHON_BIN" -m recommendation.online_consumer > logs/reco_simple_worker.log 2>&1 &
    echo $! > "$STATE/simple-worker.pid"
fi
if alive "$STATE/simple-api.pid"; then
    echo "Simple recommendation API already running (PID $(cat "$STATE/simple-api.pid"))."
else
    rm -f "$STATE/simple-api.pid"
    nohup "$PYTHON_BIN" -m recommendation.cli serve > logs/reco_simple_api.log 2>&1 &
    echo $! > "$STATE/simple-api.pid"
fi

# Do not report success before the API answers.
for _ in $(seq 1 30); do
    if "$PYTHON_BIN" -c 'import sys, urllib.request; urllib.request.urlopen(sys.argv[1], timeout=2)' \
        "http://127.0.0.1:$PORT/health/live" >/dev/null 2>&1; then
        echo "Simple recommendation API started: http://127.0.0.1:$PORT"
        echo "Kafka recommendation worker PID: $(cat "$STATE/simple-worker.pid")"
        echo "Log: $ROOT/logs/reco_simple_api.log"
        exit 0
    fi
    sleep 1
done
echo "ERROR: the API did not answer on port $PORT within 30 s. Last log lines:" >&2
tail -n 15 logs/reco_simple_api.log >&2 || true
exit 1
