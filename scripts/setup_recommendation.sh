#!/usr/bin/env bash
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
docker compose -p "${ECOMMERCE_COMPOSE_PROJECT:-ecommerce-realtime-analytics}" up -d postgres kafka
for _ in $(seq 1 30); do
  if docker exec ecommerce-postgres pg_isready -U ecommerce -d ecommerce >/dev/null 2>&1; then
    break
  fi
  sleep 2
done
docker exec -i ecommerce-postgres psql -v ON_ERROR_STOP=1 -U ecommerce -d ecommerce \
  < deploy/postgres/init/02_recommendation_tables.sql
docker exec -i ecommerce-postgres psql -v ON_ERROR_STOP=1 -U ecommerce -d ecommerce \
  < deploy/postgres/init/03_recommendation_semantic.sql
# closed_sessions và late_events không còn được job Flink ghi (không ai đọc);
# sự kiện muộn/không hợp lệ được ghi cảnh báo trong log của job.
for topic in ecommerce.reco.session_snapshots ecommerce.reco.trending_snapshots; do
  retention=604800000
  docker exec kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:19092 --create --if-not-exists \
    --topic "$topic" --partitions 3 --replication-factor 1 \
    --config "retention.ms=$retention"
done
