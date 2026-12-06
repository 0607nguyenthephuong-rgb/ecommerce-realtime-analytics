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

if [[ -s "$STATE/api.pid" ]] && kill -0 "$(cat "$STATE/api.pid")" 2>/dev/null; then
    echo "ERROR: advanced recommendation API is already running (PID $(cat "$STATE/api.pid"))." >&2
    echo "Stop it first: bash scripts/run_recommendation.sh stop-online" >&2
    exit 1
fi

if [[ -s "$STATE/simple-api.pid" ]] && kill -0 "$(cat "$STATE/simple-api.pid")" 2>/dev/null; then
    echo "Simple recommendation API already running (PID $(cat "$STATE/simple-api.pid"))."
    exit 0
fi
rm -f "$STATE/simple-api.pid"
if [[ -s "$STATE/simple-worker.pid" ]] && ! kill -0 "$(cat "$STATE/simple-worker.pid")" 2>/dev/null; then
    rm -f "$STATE/simple-worker.pid"
fi
if [[ ! -s "$STATE/simple-worker.pid" ]]; then
    nohup python -m recommendation.online_consumer > logs/reco_simple_worker.log 2>&1 &
    echo $! > "$STATE/simple-worker.pid"
fi
nohup python -m recommendation.cli serve > logs/reco_simple_api.log 2>&1 &
echo $! > "$STATE/simple-api.pid"
echo "Simple recommendation API started: http://127.0.0.1:${RECO_API_PORT:-8000}"
echo "Kafka recommendation worker PID: $(cat "$STATE/simple-worker.pid")"
echo "Log: $ROOT/logs/reco_simple_api.log"
