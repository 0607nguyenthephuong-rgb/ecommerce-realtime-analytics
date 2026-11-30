# Ecommerce Realtime Analytics

A local ecommerce pipeline that replays CSV events into Oracle, records orders and
simulated payments through a transactional outbox, and serves the results on two
independent paths:

* **lakehouse path** - Spark Structured Streaming keeps Bronze/Silver/Gold in Delta;
* **fast path** - Flink SQL keeps a 5 second realtime view in Postgres and runs a
  `MATCH_RECOGNIZE` card-testing detector.

Both paths read the same Kafka topics and never share a writer, so a failure on one
side cannot lose data on the other.

## Data flow

```text
CSV files
   |  replayed in event-time order (producer, optional simulated declines)
   v
Oracle  orders, payments, transactional outbox  (+ index on unpublished rows)
   |
   +-- outbox relay (batched, at-least-once) --> Kafka
                                                 |-- ecommerce.events.replay --> SPARK
                                                 |     Bronze -> Silver -> Gold (Delta)
                                                 |-- ecommerce.payments -------> FLINK
                                                 |     TUMBLE 5s metrics -> Postgres -> Grafana
                                                 |     MATCH_RECOGNIZE CEP -> Kafka ecommerce.alerts
                                                 |                        -> Postgres fraud_alerts -> Grafana
```

Spark reads the analytics topic into **Bronze** (raw), validates and deduplicates
records in **Silver** (Delta, CDF enabled), and aggregates daily product metrics in
**Gold**. Invalid records go to a quarantine Delta table. Payment processing is a
simulation; there is no external payment gateway.

Flink reads both topics, unions them, and uses the **Kafka record timestamp** as row
time, because the replayed dataset carries 2019 event times and the dashboard must
follow wall-clock time.

## Project structure

```text
ecommerce/
|-- data/                 # Local input CSV files (git-ignored)
|-- examples/             # Small sample CSV for a quick run
|-- ingestion/            # Oracle schema, order/payment processing
|-- producer/             # CSV replay and Oracle-to-Kafka outbox relay
|-- streaming/            # Spark Bronze, Silver, Gold jobs
|-- deploy/               # Flink stack, Postgres serving schema, Grafana provisioning
|-- docs/                 # Architecture report
|-- scripts/              # Pipeline, producer, maintenance, demo traffic
|-- tests/                # Pipeline, payment and pytest wrappers
|-- docker-compose.yml    # Oracle, Kafka, PostgreSQL
|-- requirements.txt
```

`lakehouse/`, `logs/` and the archived `lakehouse.*/` copies are runtime artefacts
and are git-ignored.

## Requirements

WSL or Linux with Docker Compose, Java 17, Spark 3.5.8 (`spark-submit` on `PATH`),
and the `ecommerce` conda environment. Install Python dependencies with
`pip install -r requirements.txt` (add `pytest` for the test suite). Docker pulls the
Flink 1.20.3 image; the connector JARs are fetched by `scripts/fetch_jars.sh`.

```bash
conda activate ecommerce
export PYSPARK_PYTHON="$CONDA_PREFIX/bin/python"
export PYSPARK_DRIVER_PYTHON="$CONDA_PREFIX/bin/python"
```

## Quick start

All scripts run from the project root. The two modes exist because an 11 GB WSL host
cannot hold three Spark drivers and a Flink cluster at the same time.

### A. Backfill (Spark lakehouse)

```bash
bash scripts/mode.sh backfill           # Flink/Grafana/Kafdrop off, postgres+kafka on
bash scripts/run_pipeline.sh            # terminal 1
ECOMMERCE_DATA_DIR=data/clean bash scripts/run_producer.sh \
    --max-events 1000000 --speed 100000 --decline-rate 0.05   # terminal 2
```

### B. Realtime demo (Flink fast path + CEP)

```bash
PYTHON_BIN="$CONDA_PREFIX/bin/python" bash scripts/mode.sh demo
python scripts/gen_demo_traffic.py --rate 5 --decline-pct 20 --card-testing-every 30
```

Grafana <http://localhost:3000> (admin/admin) - Flink UI <http://localhost:8081> -
Kafdrop <http://localhost:9000> - Spark History Server <http://localhost:18080>.

### After a reboot

```bash
docker compose up -d oracle kafka postgres
PYTHON_BIN="$CONDA_PREFIX/bin/python" bash scripts/mode.sh demo
```

## Script guide

| Script | When to run it |
| --- | --- |
| `scripts/run_pipeline.sh` | Start Kafka, initialise Oracle, run Bronze/Silver/Gold plus the outbox relay. |
| `scripts/run_producer.sh` | Replay CSV rows into Oracle. `--decline-rate` simulates declined payments. |
| `scripts/mode.sh backfill\|demo\|status` | Switch between the two RAM profiles and show what is running. |
| `scripts/gen_demo_traffic.py` | Emit live demo traffic through Oracle (keeps the whole chain exercised). |
| `scripts/fetch_jars.sh` | Download the Flink Kafka/JDBC connector JARs (pinned, zip-verified). |
| `scripts/init_rt_tables.sh` | Create the Postgres serving tables (`rt_payment_minute`, `fraud_alerts`). |
| `scripts/flink_submit.sh all\|metrics\|cep` | Submit the Flink SQL jobs. |
| `scripts/compact.sh [hours]` | `OPTIMIZE` + `VACUUM` on Silver/Gold (small-file fix). |
| `scripts/dq_checks.py` | Data-quality assertions; exits non-zero on failure. |
| `scripts/replay_quarantine.py --stats\|--export\|--publish` | Inspect, export, and republish quarantined events. |
| `scripts/history_server.sh start\|stop\|status` | Spark History Server for completed batches. |
| `scripts/reset_kafka.sh`, `scripts/reset_oracle.sh` | Reset topics / Oracle rows. `reset_oracle_fast.sh` uses `TRUNCATE`. |

## Assumptions

The public dataset has no `payment_outcome` and no `quantity` column, so:

* `quantity` defaults to **1**; `purchase_count` is therefore also the units sold.
* payment outcomes are **simulated** (`--decline-rate`, deterministic per event id).
* revenue uses the simulated product catalogue price at checkout time.

Negative prices in the raw dataset (131 rows) are filtered into `data/clean/` because
the producer fails fast on invalid amounts; the original CSV is left untouched.

## Testing

```bash
python -m pytest tests/ -q          # 3 checks: oracle payments, silver, gold
python scripts/dq_checks.py         # 12 lakehouse assertions (needs spark-submit)
```

`tests/conftest.py` adds Spark's PySpark and py4j to `sys.path` and requests the Delta
package through `PYSPARK_SUBMIT_ARGS`, so the script-style checks also run under
pytest.

## Measured results (1,000,000 events)

| Metric | Value |
| --- | --- |
| Oracle rows | 1,000,003 events, 52,835 orders, 1,735 bytes/event |
| Kafka | 997,355 analytics + 2,645 declined |
| Silver | 997,355 rows, 997,355 unique event ids, quarantine 0 |
| Gold | 154,428 product-day rows, 2019-10-01..10-07 |
| Revenue | 246,596.28 over 50,188 purchases (AOV 4.91) |
| Outbox relay | 24 -> 64+ events/s (batch + index) |
| Silver files | 166 -> 1 active file (108 MB) after `OPTIMIZE` |
| Data quality | 12/12 checks pass |
| Flink latency | avg 8.7 s, max 16.5 s (5 s window + 2 s watermark) |
| Fault tolerance | `docker stop` TaskManager -> RESTARTING -> restored from checkpoint, 0 duplicate rows |
| RAM | 6.4 GB demo (2 Flink jobs), ~7.6 GB backfill (3 Spark apps) |

See [docs/ARCHITECTURE_REPORT.md](docs/ARCHITECTURE_REPORT.md) for the full report:
architecture, trade-offs, incident log and runbook.
