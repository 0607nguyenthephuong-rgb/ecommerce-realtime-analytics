# Phase 1 - Flink fast path (realtime payments)

Đường ống phụ, chạy song song với lakehouse Spark/Delta:

```
Kafka ecommerce.events.replay (purchase/SUCCEEDED) --\
Kafka ecommerce.payments      (DECLINED) ------------+--> FLINK SQL (UNION ALL)
                                                            TUMBLE 5s, watermark 2s
                                                              |
                                                    Postgres rt_payment_minute (upsert)
                                                              |
                                                        Grafana :3000
```

Thời gian của nhánh realtime là **Kafka record timestamp** (`METADATA FROM 'timestamp'`),
không phải `event_time` trong payload (dataset replay là năm 2019).

## Điều kiện

- Main stack đang chạy: `docker compose up -d postgres kafka ecommerce-oracle`
- JAR đã tải: `bash scripts/fetch_jars.sh`
- WSL 11 GB dùng **chế độ thay ca** (`scripts/mode.sh`), không chạy Spark và Flink cùng lúc

## A. Backfill (Flink TẮT) - khoảng 7,6 GB RAM

```bash
bash scripts/mode.sh backfill          # tắt Flink, bật postgres+kafka

# terminal 1
bash scripts/run_pipeline.sh

# terminal 2
ECOMMERCE_DATA_DIR=data/clean bash scripts/run_producer.sh \
    --max-events 1000000 --speed 100000 --decline-rate 0.05
```

**Gate truoc khi sang B:**

| Kiem tra | Lenh |
| --- | --- |
| outbox publish het | `SELECT COUNT(*) FROM payment_outbox WHERE published_at IS NULL` = 0 |
| Spark bat kip | `logs/silver.log`, `logs/gold.log` khong con batch moi; 0 `Traceback` |
| payments co du lieu | `SELECT COUNT(*) FROM payment_outbox WHERE topic='ecommerce.payments'` (~2,6k) |

## B. Demo (Spark TẮT) - khoảng 7,2 GB RAM

```bash
bash scripts/mode.sh demo
# tuong duong:
#   pkill run_pipeline -> fetch_jars check -> up postgres,kafka -> up flink/grafana/kafdrop
#   -> chown /opt/flink/state -> init_rt_tables.sh -> flink_submit.sh

python scripts/gen_demo_traffic.py --rate 5 --decline-pct 20 \
    --card-testing-every 60 --duration 900
```

Mo: Grafana http://localhost:3000 (admin/admin) - Flink UI http://localhost:8081 -
Kafdrop http://localhost:9000.

## Kiem tra nhanh

```bash
docker compose -f deploy/flink/docker-compose.flink.yml ps
docker exec ecommerce-postgres psql -U ecommerce -d ecommerce \
  -c 'SELECT status, count(*), sum(amount_sum) FROM rt_payment_minute GROUP BY 1'
docker exec ecommerce-postgres psql -U ecommerce -d ecommerce \
  -c 'SELECT max(latency_ms) FROM v_rt_latency'
```

## Su co thuong gap

| Trieu chung | Nguyen nhan | Xu ly |
| --- | --- | --- |
| `ClassNotFoundException: kafka` / `jdbc` | JAR chua tai, Docker mount thu muc rong | `bash scripts/fetch_jars.sh` roi `up -d --force-recreate` |
| `Permission denied /opt/flink/state` | volume tao boi root, Flink chay uid 9999 | buoc `chown` trong `mode.sh demo` |
| Job khong ra so lieu | chua co message moi (`latest-offset`) | chay `gen_demo_traffic.py` |
| Cua so khong dong | partition idle chan watermark | da set `table.exec.source.idle-timeout=5s` |
| `No data` tren Grafana | panel dung `event_time` 2019 | dung `window_start` (kafka time) |
| Network not found | main stack chua up | `docker compose up -d postgres kafka oracle` |
