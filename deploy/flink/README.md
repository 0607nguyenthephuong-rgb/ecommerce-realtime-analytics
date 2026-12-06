# Phase 1 - Flink fast path (realtime payments)

A side pipeline that runs alongside the Spark/Delta lakehouse:

```text
Kafka ecommerce.events.replay (purchase/SUCCEEDED) --\
Kafka ecommerce.payments      (DECLINED) ------------+--> FLINK SQL (UNION ALL)
                                                            TUMBLE 5s, watermark 2s
                                                              |
                                                    Postgres rt_payment_minute (upsert)
                                                              |
                                                        Grafana :3000
```

The realtime path uses the **Kafka record timestamp** (`METADATA FROM 'timestamp'`) as
row time, not the payload `event_time`: the replayed dataset carries 2019 timestamps,
so windows and the dashboard have to follow wall-clock time.

## Which Compose file starts Flink

Flink itself is started from the **main** `docker-compose.yml`
(`docker compose --profile recommendation up -d flink-jobmanager flink-taskmanager`);
`scripts/mode.sh`, `scripts/flink_submit.sh` and `scripts/run_recommendation.sh`
all expect that. `deploy/flink/docker-compose.flink.yml` starts Grafana and
Kafdrop by default. It also contains a second copy of the Flink services under
the `flink-standalone` profile (off by default), because both files give the
containers the same names and cannot run together. Use only one of them.

## Prerequisites

- Main stack running: `docker compose up -d postgres kafka oracle`
- JARs downloaded: `bash scripts/fetch_jars.sh`
- On an 11 GB WSL host use **shift mode** (`scripts/mode.sh`): never run Spark and
  Flink at the same time.

## A. Backfill (Flink OFF) - about 7.6 GB RAM

```bash
bash scripts/mode.sh backfill          # stops Flink, starts postgres + kafka

# terminal 1
bash scripts/run_pipeline.sh

# terminal 2
ECOMMERCE_DATA_DIR=data/clean bash scripts/run_producer.sh \
    --max-events 1000000 --speed 100000 --decline-rate 0.05
```

**Gate before switching to B:**

| Check | Command |
| --- | --- |
| Outbox fully published | `SELECT COUNT(*) FROM payment_outbox WHERE published_at IS NULL` = 0 |
| Spark caught up | last `logs/silver.log` and `logs/gold.log` batches show no new rows; 0 `Traceback` |
| Payments have data | `SELECT COUNT(*) FROM payment_outbox WHERE topic='ecommerce.payments'` (~2.6k) |

## B. Demo (Spark OFF) - about 7.2 GB RAM

```bash
bash scripts/mode.sh demo
# expands to: pkill run_pipeline -> JAR check -> up postgres,kafka -> up flink/grafana/kafdrop
#             -> chown /opt/flink/state -> init_rt_tables.sh -> flink_submit.sh -> start relay

python scripts/gen_demo_traffic.py --rate 5 --decline-pct 20 \
    --card-testing-every 30 --duration 900
```

Open Grafana <http://localhost:3000> (admin/admin), Flink UI <http://localhost:8081>
and Kafdrop <http://localhost:9000>.

## Quick checks

```bash
docker compose --profile recommendation ps
curl -s localhost:8081/jobs/overview | python -m json.tool | grep -E '"(name|state)"'
docker exec ecommerce-postgres psql -U ecommerce -d ecommerce \
  -c 'SELECT status, count(*), sum(amount_sum) FROM rt_payment_minute GROUP BY 1'
docker exec ecommerce-postgres psql -U ecommerce -d ecommerce \
  -c 'SELECT count(*) FROM fraud_alerts'
```

## Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| `ClassNotFoundException: kafka` / `jdbc` | JARs missing, Docker mounted an empty directory | `bash scripts/fetch_jars.sh` then `up -d --force-recreate` |
| `Permission denied /opt/flink/state` | Volume owned by root while Flink runs as uid 9999 | the `chown` step inside `mode.sh demo` |
| No rows in Postgres | No new messages (`latest-offset`) | run `scripts/gen_demo_traffic.py` |
| Windows never close | Idle partition blocks the watermark | `table.exec.source.idle-timeout=5s` is already set |
| Grafana shows "No data" | Panel used 2019 `event_time` | use `window_start` (Kafka time) |
| Network not found | Main stack is down | `docker compose up -d postgres kafka oracle` |
