#!/usr/bin/env bash
# Runs against a fresh throwaway PostgreSQL cluster; never touches existing data.
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
SMOKE_DIR="$(mktemp -d /tmp/reco-smoke-pg-XXXXXX)"
PORT="$(python - <<'PY'
import socket
with socket.socket() as sock:
    sock.bind(('127.0.0.1', 0))
    print(sock.getsockname()[1])
PY
)"
PG_BIN=""
for candidate in /usr/lib/postgresql/*/bin; do
  if [[ -x "$candidate/initdb" && -x "$candidate/pg_ctl" ]]; then PG_BIN="$candidate"; fi
done
DB_CONTAINER=""
cleanup() {
  if [[ -n "$PG_BIN" && -f "$SMOKE_DIR/data/PG_VERSION" ]]; then
    "$PG_BIN/pg_ctl" -D "$SMOKE_DIR/data" -m immediate stop >/dev/null 2>&1 || true
  fi
  if [[ -n "$DB_CONTAINER" ]]; then docker rm -f "$DB_CONTAINER" >/dev/null 2>&1 || true; fi
}
trap cleanup EXIT
if [[ -n "$PG_BIN" && "$(id -u)" != 0 ]]; then
  "$PG_BIN/initdb" -D "$SMOKE_DIR/data" -A trust -U ecommerce --no-instructions >/dev/null
  "$PG_BIN/pg_ctl" -D "$SMOKE_DIR/data" \
    -o "-p $PORT -h 127.0.0.1 -k $SMOKE_DIR" -l "$SMOKE_DIR/server.log" start >/dev/null
  "$PG_BIN/createdb" -h 127.0.0.1 -p "$PORT" -U ecommerce ecommerce
  DSN="postgresql://ecommerce@127.0.0.1:$PORT/ecommerce"
  psql "$DSN" -v ON_ERROR_STOP=1 -f deploy/postgres/init/02_recommendation_tables.sql >/dev/null
elif command -v docker >/dev/null; then
  DB_CONTAINER="reco-smoke-$$"
  docker run -d --name "$DB_CONTAINER" -e POSTGRES_USER=ecommerce \
    -e POSTGRES_PASSWORD=smoke -e POSTGRES_DB=ecommerce \
    -p "127.0.0.1:$PORT:5432" postgres:17 >/dev/null
  for _ in $(seq 1 30); do
    if docker exec "$DB_CONTAINER" pg_isready -U ecommerce -d ecommerce >/dev/null 2>&1; then break; fi
    sleep 1
  done
  docker exec -i "$DB_CONTAINER" psql -v ON_ERROR_STOP=1 -U ecommerce -d ecommerce \
    < deploy/postgres/init/02_recommendation_tables.sql >/dev/null
  DSN="postgresql://ecommerce:smoke@127.0.0.1:$PORT/ecommerce"
else
  echo "PostgreSQL binaries or Docker are required for the isolated smoke test" >&2
  exit 1
fi
export PYTHONPATH="$ROOT"
export PYSPARK_PYTHON="$(command -v python)"
export PYSPARK_DRIVER_PYTHON="$PYSPARK_PYTHON"
spark-submit --packages io.delta:delta-spark_2.12:3.3.2 \
  tests/recommendation/smoke_e2e.py --dsn "$DSN"
