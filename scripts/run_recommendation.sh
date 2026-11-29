#!/usr/bin/env bash
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
COMPOSE=deploy/flink/docker-compose.flink.yml
export ECOMMERCE_DOCKER_NETWORK="${ECOMMERCE_DOCKER_NETWORK:-${ECOMMERCE_COMPOSE_PROJECT:-ecommerce}_default}"
STATE="$ROOT/recommendation-state"
mkdir -p "$STATE" "$ROOT/logs"

case "${1:-}" in
  build)
    mvn -f flink-recommendation/pom.xml -DskipTests package
    ;;
  setup)
    bash scripts/setup_recommendation.sh
    ;;
  start-online)
    if [[ ! -s flink-recommendation/target/flink-recommendation-1.0.0.jar ]]; then
      echo "Build the Flink JAR first: bash scripts/run_recommendation.sh build" >&2
      exit 1
    fi
    bash scripts/fetch_jars.sh
    bash scripts/setup_recommendation.sh
    docker compose -f "$COMPOSE" up -d flink-jobmanager flink-taskmanager
    if [[ ! -s "$STATE/flink-job-id" ]]; then
      restore=()
      if [[ -s "$STATE/savepoint-path" ]]; then
        restore=(-s "$(cat "$STATE/savepoint-path")")
      fi
      output="$(docker compose -f "$COMPOSE" exec -T flink-jobmanager \
        ./bin/flink run -d "${restore[@]}" -c ecommerce.recommendation.RecommendationJob \
        /opt/flink/usrlib/flink-recommendation.jar)"
      echo "$output"
      job_id="$(echo "$output" | sed -n 's/.*JobID \([0-9a-f]\{32\}\).*/\1/p' | tail -1)"
      if [[ -z "$job_id" ]]; then
        echo "Could not parse Flink job ID; inspect Flink dashboard before retry." >&2
        exit 1
      fi
      echo "$job_id" > "$STATE/flink-job-id"
    fi
    if [[ -s "$STATE/projection.pid" ]] && ! kill -0 "$(cat "$STATE/projection.pid")" 2>/dev/null; then
      rm -f "$STATE/projection.pid"
    fi
    if [[ ! -s "$STATE/projection.pid" ]]; then
      nohup python -m recommendation.cli project-stream > logs/reco_projection.log 2>&1 &
      echo $! > "$STATE/projection.pid"
    fi
    if [[ -s "$STATE/api.pid" ]] && ! kill -0 "$(cat "$STATE/api.pid")" 2>/dev/null; then
      rm -f "$STATE/api.pid"
    fi
    if [[ ! -s "$STATE/api.pid" ]]; then
      nohup python -m recommendation.cli serve > logs/reco_api.log 2>&1 &
      echo $! > "$STATE/api.pid"
    fi
    ;;
  status)
    for role in projection api; do
      if [[ -s "$STATE/$role.pid" ]] && kill -0 "$(cat "$STATE/$role.pid")" 2>/dev/null; then
        echo "$role PID $(cat "$STATE/$role.pid") running"
      else
        echo "$role stopped"
      fi
    done
    if [[ -s "$STATE/flink-job-id" ]]; then
      echo "Flink job $(cat "$STATE/flink-job-id")"
    fi
    ;;
  stop-online)
    if [[ -s "$STATE/flink-job-id" ]]; then
      output="$(docker compose -f "$COMPOSE" exec -T flink-jobmanager \
        ./bin/flink stop --savepointPath file:///opt/flink/state/savepoints \
        "$(cat "$STATE/flink-job-id")")"
      echo "$output"
      savepoint="$(echo "$output" | sed -n 's/.*Path: \(.*\)$/\1/p' | tail -1)"
      if [[ -z "$savepoint" ]]; then
        echo "Flink did not report a savepoint; job ID retained for inspection." >&2
        exit 1
      fi
      echo "$savepoint" > "$STATE/savepoint-path"
      rm -f "$STATE/flink-job-id"
    fi
    for role in projection api; do
      if [[ -s "$STATE/$role.pid" ]]; then
        pid="$(cat "$STATE/$role.pid")"
        kill "$pid" 2>/dev/null || true
        rm -f "$STATE/$role.pid"
      fi
    done
    ;;
  *)
    echo "usage: $0 {build|setup|start-online|status|stop-online}" >&2
    exit 2
    ;;
esac
