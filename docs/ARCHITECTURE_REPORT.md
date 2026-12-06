# Architecture Report - Ecommerce Realtime Analytics

## 1. Summary

The system turns CSV clickstream logs into two data products that run side by side:

* **Lakehouse (Spark + Delta)** - historical data with ACID transactions, time travel
  and merge-based deduplication, used for analytics;
* **Fast path (Flink + Postgres)** - a 5 second realtime view and a sequence-based
  fraud detector built with `MATCH_RECOGNIZE`.

The source of truth is Oracle with a **transactional outbox**, so events are not lost
when Kafka or a streaming job fails. The two paths share neither a writer nor state,
so a failure on one side cannot damage the other.

Measured on 1,000,000 events: 997,355 analytics events and 2,645 declined payments;
Silver holds 997,355 rows with no duplicates, Gold holds 154,428 product-day rows and
246,596.28 in revenue; all 12 data-quality checks pass; compaction reduced Silver from
166 files to 1; stopping the TaskManager restores from checkpoint without duplicates.

## 2. Goals and scope

**Goals**

1. Simulate an ecommerce transaction flow (orders, payments) with a consistent outbox.
2. Build a three-layer lakehouse with deduplication, quarantine and KPI aggregation.
3. Add a genuinely fast (seconds) realtime path without disturbing the lakehouse.
4. Prove fault tolerance: stop a TaskManager, recover from checkpoint, no duplicate rows.
5. Ship a reproducible test suite and operations runbook.

**Out of scope (future work)**: Debezium CDC instead of the polling relay, MinIO/S3 for
the lakehouse, Schema Registry + Avro, Prometheus, advanced BI (Trino/Superset), and
supervised machine learning.

## 3. Architecture

```text
CSV -> producer -> Oracle (orders, payments, outbox + pending index)
                        | outbox relay (batch 5000, at-least-once)
                        v
                     Kafka
        +---------------+------------------+
        |                                  |
  Spark Structured Streaming           Flink SQL 1.20
  Bronze -> Silver -> Gold (Delta)     job 1: TUMBLE 5s -> Postgres -> Grafana
  quarantine, CDF, MERGE               job 2: MATCH_RECOGNIZE -> Kafka alerts
                                                          -> Postgres fraud_alerts -> Grafana
```

| Component | Role | Technology |
| --- | --- | --- |
| Ingestion | Records the transaction truth and the outbox | Python, Oracle 26ai Free |
| Transport | Event backbone with offset replay | Kafka 4.2.2 (KRaft, 3 partitions per topic) |
| Lakehouse | History, ACID, MERGE, time travel | Spark 3.5.8 + Delta 3.3.2 |
| Fast path | 5 second windows and CEP | Flink 1.20.3 + Kafka/JDBC connectors |
| Realtime serving | Small tables, upserts, fast reads | Postgres 17 |
| Dashboards | Realtime metrics and alerts | Grafana 11.3 (provisioned) |
| Observability | Messages/offsets, job graph, batch history | Kafdrop, Flink UI, Spark History Server |

### 3.1 Data contracts

`ecommerce.events.replay` (every event; purchases carry payment fields):

```json
{"event_id":"...","event_time":"2019-10-01T00:00:32+00:00","event_type":"purchase",
 "product_id":5779403,"category_id":"...","brand":"...","price":"12.22",
 "user_id":429681830,"user_session":"...","ingestion_time":1792925736.71,
 "quantity":2,"order_id":"...","payment_id":"...","payment_status":"SUCCEEDED"}
```

`ecommerce.payments` (declined payments only - no price/category/brand):

```json
{"event_id":"...","event_time":"2020-04-01T00:00:02+00:00","event_type":"payment_failed",
 "user_id":4245,"product_id":99112345,"quantity":1,"amount":"19.90",
 "order_id":"...","payment_id":"...","payment_status":"DECLINED"}
```

`ecommerce.alerts` (CEP output): `alert_type`, `user_id`, `first_decline`,
`approved_at`, `declines`, `avg_declined_amount`, `approved_amount`, `detected_at`.

Implementation notes: `event_time` is ISO-8601 with a `T` separator and `+00:00`
offset and no milliseconds; `price`/`amount` are **strings**, so every job casts them
to `DECIMAL(20,2)`.

### 3.2 Consistency model

| Hop | Semantics | Compensation |
| --- | --- | --- |
| Oracle -> Kafka | at-least-once | outbox + `published_at` set only after Kafka acks |
| Kafka -> Bronze | exactly-once offset reads | Spark checkpoints; appends may repeat |
| Bronze -> Silver | idempotent | `MERGE ON event_id` (verified: 5,000 repeated messages produced 0 new rows) |
| Silver -> Gold | idempotent | `MERGE` over CDF, recompute by key |
| Kafka -> Flink -> Postgres | exactly-once state, at-least-once sink | 10 s checkpoints + primary-key upserts |

## 4. Phases

| Phase | Content | Status |
| --- | --- | --- |
| 0 | Outbox, batched relay, outbox index, pinned image, `.env.example`, `--decline-rate` | Done |
| 1 | Flink fast path: two Kafka sources, union, TUMBLE 5 s, Postgres + Grafana + Kafdrop | Done |
| 2 | Card-testing CEP: `MATCH_RECOGNIZE`, dual sink (Kafka + Postgres), Grafana panel | Done |
| 3 | Compaction, data-quality checks, DLQ export/publish, Spark History Server, opt-in Delta Bronze | Done |

## 5. Measurements

### 5.1 Backfill of 1,000,000 events

| Metric | Value |
| --- | --- |
| Events ingested into Oracle | 1,000,003 |
| Orders (including declined) | 52,835 |
| Declined payments (5% of purchases) | 2,645 |
| Analytics / payments messages | 997,355 / 2,645 |
| Silver | 997,355 rows, 997,355 unique event ids, quarantine 0 |
| Silver by event type | view 419,901; cart 365,975; remove 161,291; purchase 50,188 |
| Gold | 154,428 rows, 2019-10-01..2019-10-07 |
| Revenue | 246,596.28 (AOV 4.91; purchase/view 12.0%) |
| Oracle size | about 1.7 GB (1,735 bytes/event) |
| Oracle Free 12 GB ceiling | roughly 4.5 million events remain safe |

### 5.2 Performance and operations

| Metric | Before | After |
| --- | --- | --- |
| Outbox relay | 24 events/s (one message per flush) | 64+ events/s (batch 5000 + index) |
| Silver active files | 166 files (10-30 s micro-batches) | **1 file** (108 MB) |
| Gold active files | 151 files | **7 files** (one per day) |
| Realtime latency | - | avg 8.7 s, max 16.5 s |
| RAM in demo mode (2 Flink jobs) | - | 6.4 / 11 GB |
| RAM in backfill mode (3 Spark apps) | - | about 7.6 / 11 GB |

### 5.3 Tests

| Test | Result |
| --- | --- |
| `pytest tests/` | **3 passed in 76.02 s** |
| `scripts/dq_checks.py` | **12/12 PASS** (unique ids, no nulls, price >= 0, valid event types, gold matches silver, no duplicates) |
| TaskManager fault tolerance | RUNNING -> RESTARTING -> RUNNING; `rt_payment_minute` stayed at 996 rows / 1,739 transactions and `fraud_alerts` at 7 rows; primary keys unique (996/996 and 7/7) |
| Checkpoints | job1 restored=5, completed=762, failed=0; job2 restored=5, completed=761, failed=0 |

## 6. Trade-offs

| Decision | Reason | Accepted cost |
| --- | --- | --- |
| Dual path (Spark + Flink) | Spark micro-batches (10-30 s) are too slow for alerting; Flink delivers 5-9 s | Two engines to operate, +3 GB RAM |
| Flink does not write Delta | Avoids two writers on one table; the Delta/Flink connector is less mature | Realtime data is not part of the lakehouse |
| Postgres as serving layer | Already in the compose file, primary-key upserts | No sub-millisecond cache (not needed) |
| Row time = Kafka timestamp | The replayed dataset carries 2019 timestamps | Windows are ingest-time, not event-time |
| JDBC sink uses `TIMESTAMP(3)` + casts | The connector cannot convert `TIMESTAMP_LTZ` | Containers must run with `TZ=UTC` |
| `--decline-rate` simulation | The dataset has no payment outcome column | Decline figures are simulated and explicitly flagged |
| `quantity = 1` | The dataset has no quantity column | `purchase_count` is also the unit count |
| Bronze stays Parquet by default | Protects existing data and checkpoints | Delta is opt-in through environment variables |
| Shift modes (11 GB host) | Cannot hold both paths at once | The lakehouse is static while the realtime demo runs |
| Single Kafka broker, RF=1 | Local resource budget | Cannot survive broker loss |

## 7. Incident log and fixes

| # | Incident | Root cause | Fix |
| --- | --- | --- | --- |
| 1 | `Failed to find data source: kafka` | 11 of 14 ivy JARs were 0 bytes after a failed download | Deleted and re-downloaded; `fetch_jars.sh` now validates every JAR with `zipfile.testzip()` |
| 2 | Oracle image pull `i/o timeout` | ISP DNS returned an IP that did not serve TLS | Fixed container DNS (`/etc/docker/daemon.json`) and pinned the image by digest |
| 3 | Producer stopped mid-replay | 131 rows have negative prices and validation fails fast | Filtered into `data/clean/` while preserving the line numbers of the first 50k events |
| 4 | Relay managed only 8-16 events/s | Full scan of the outbox plus one message per flush | Added index `(published_at, created_at)` and `--batch-size 5000` |
| 5 | Pipeline died right after start | Gold checkpoint had a commit but the Gold table was missing | The guardrail caught it; moved the broken lakehouse aside and restarted clean |
| 6 | Oracle reset hung for hours | `DELETE` of 1M outbox rows plus a 1 GB undo rollback | Added `reset_oracle_fast.sh` (TRUNCATE) and recreated the volume when needed |
| 7 | Flink job stuck in RESTARTING | JDBC connector does not support `TIMESTAMP_LTZ` | Sink uses `TIMESTAMP(3)` + casts and containers run with `TZ=UTC` |
| 8 | Grafana had no datasource or dashboard | Compose mounted `./grafana` one directory too deep | Changed the mounts to `../grafana/...` |
| 9 | CEP produced no alerts | `mode.sh demo` also stopped the outbox relay | `mode.sh` now starts the relay in demo mode |
| 10 | `MATCH_RECOGNIZE` never matched | Four events shared one millisecond, so ordering was undefined | The generator now inserts 0.4 s gaps inside the D-D-D-A chain |
| 11 | Kafka/Flink did not start after reboot | Those services have no restart policy | Recover with `docker compose up -d` followed by `mode.sh demo` |

## 8. Runbook

```bash
# A. Backfill
bash scripts/mode.sh backfill
bash scripts/run_pipeline.sh
ECOMMERCE_DATA_DIR=data/clean bash scripts/run_producer.sh \
    --max-events 1000000 --speed 100000 --decline-rate 0.05

# B. Realtime demo + CEP
PYTHON_BIN="$PWD/.venv/bin/python" bash scripts/mode.sh demo
python scripts/gen_demo_traffic.py --rate 5 --decline-pct 20 --card-testing-every 30

# C. Maintenance
bash scripts/compact.sh 168
spark-submit --packages io.delta:delta-spark_2.12:3.3.2 scripts/dq_checks.py
bash scripts/history_server.sh start

# D. After a reboot
docker compose up -d oracle kafka postgres
PYTHON_BIN=... bash scripts/mode.sh demo

# E. Reset
bash scripts/reset_kafka.sh   # after archiving the lakehouse
bash scripts/reset_oracle_fast.sh
```

Dashboards: Grafana 3000 (`admin` / `$GRAFANA_ADMIN_PASSWORD`, mặc định `admin` — đổi trong `.env` khi không chạy cục bộ) - Flink UI 8081 - Kafdrop 9000 - History 18080.

## 9. Assumptions

1. `price` is the unit price and `quantity` is 1 (the dataset has no quantity column).
2. Payment outcomes are simulated with `--decline-rate`, deterministically per `event_id`.
3. Gold revenue equals the catalogue price at checkout multiplied by quantity.
4. `event_id` is `sha256(<relative path>:<line number>)`, so replaying the same file is idempotent.

## 10. Limitations and future work

* The relay still polls Oracle -> **Debezium with the Outbox Event Router**.
* Single Kafka broker, PLAINTEXT, credentials in compose -> SASL/TLS and a secrets manager.
* Lakehouse on the local filesystem -> **MinIO/S3**; Bronze Parquet -> Delta as the default.
* No Schema Registry/Avro yet -> stricter data contracts.
* No Prometheus yet; note that Spark does not use a consumer group, so freshness and
  checkpoint offsets are the right lag signals.
* Latency of 8.7 s can drop to roughly 3-5 s with a 3 s window and 0.5 s relay polling.
* Supervised fraud ML needs labels; rules and CEP are used instead.

## 11. Reproduction

```bash
git checkout <branch>
source .venv/bin/activate
bash scripts/fetch_jars.sh
bash scripts/mode.sh backfill && bash scripts/run_pipeline.sh     # terminal 1
ECOMMERCE_DATA_DIR=data/clean bash scripts/run_producer.sh --max-events 1000000 \
    --speed 100000 --decline-rate 0.05                             # terminal 2
python -m pytest tests/ -q
bash scripts/compact.sh 168
PYTHON_BIN=$CONDA_PREFIX/bin/python bash scripts/mode.sh demo
```
