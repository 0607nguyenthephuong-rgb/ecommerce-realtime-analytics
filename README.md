# Ecommerce Realtime Analytics

A local ecommerce pipeline that replays CSV events into Oracle, processes simulated orders and payments, and streams committed results through Kafka and Spark into a lakehouse.

## Data flow

```text
CSV files
   │  replayed in event-time order
   ▼
Oracle ── orders, payment results, transactional outbox
   │
   └── outbox relay ──► Kafka (one broker)
                         ├── ecommerce.events.replay ──► Bronze ──► Silver ──► Gold
                         └── ecommerce.payments      ──► declined payments
```

The CSV producer sends events directly to Oracle. Oracle records orders and simulated payment outcomes, then stores publishable events in an outbox in the same transaction. The relay sends committed outbox events to Kafka. Successful purchases and shopping activity feed the analytics topic; declined payments use the payments topic.

Spark reads the analytics topic into **Bronze** (raw Parquet), validates and deduplicates records in **Silver** (Delta), and aggregates daily product metrics in **Gold** (Delta). Invalid records are written to a quarantine Delta table. Payment processing is a simulation; no external payment gateway is involved.

## Project structure

```text
ecommerce/
├── data/                 # Local input CSV files (not tracked by Git)
├── examples/             # Small sample CSV for a quick run
├── ingestion/            # Oracle schema and order/payment processing
├── notebooks/            # Read-only Bronze, Silver, and Gold inspection
├── producer/             # CSV replay and Oracle-to-Kafka outbox relay
├── streaming/            # Spark Bronze, Silver, and Gold jobs
├── scripts/              # Pipeline, producer, Oracle setup, Kafka reset
├── tests/                # Pipeline and payment checks
├── lakehouse/            # Generated tables and streaming checkpoints
├── logs/                 # Generated job logs
├── docker-compose.yml    # Local Oracle, Kafka, and PostgreSQL services
└── requirements.txt      # Python dependencies
```

The `lakehouse/` and `logs/` directories are created at runtime and are not tracked by Git.

## Run locally

Use WSL or Linux with Docker Compose, Java, Spark 3.5.8 (`spark-submit` on `PATH`), and the `ecommerce` conda environment. Install Python dependencies with `pip install -r requirements.txt`. Spark downloads its Kafka and Delta packages on the first run.

In each terminal, activate the environment and point Spark to its Python interpreter:

```bash
conda activate ecommerce
export PYSPARK_PYTHON="$CONDA_PREFIX/bin/python"
export PYSPARK_DRIVER_PYTHON="$CONDA_PREFIX/bin/python"
```

Start Oracle, Kafka, the outbox relay, and the Spark jobs in one terminal:

```bash
bash scripts/run_pipeline.sh
```

Replay the sample CSV into Oracle from another terminal:

```bash
ECOMMERCE_DATA_DIR=examples bash scripts/run_producer.sh --max-events 3 --speed 1000000
```

By default, the producer reads CSV files from `data/`. Set `ECOMMERCE_DATA_DIR` to another directory to change the source. Pipeline logs appear in `logs/`; Bronze, Silver, Gold, and quarantine tables appear under `lakehouse/`.

## Inspect the lakehouse

Open [`notebooks/inspect_lakehouse.ipynb`](notebooks/inspect_lakehouse.ipynb) in VS Code with the `ecommerce` Python kernel. The notebook reads Bronze as Parquet and Silver/Gold as Delta tables, then shows schemas, row counts, sample records, and Parquet file paths. It does not write to the lakehouse. One-time kernel setup, if needed:

```bash
conda activate ecommerce
python -m pip install ipykernel
python -m ipykernel install --user --name ecommerce --display-name "Python (ecommerce)"
```

## Script guide

Run these commands from the project root, after activating the conda environment:

| Script | When to run it |
| --- | --- |
| `scripts/run_pipeline.sh` | Start the local services, initialize Oracle, and run the outbox relay plus all three Spark jobs. Keep this terminal open; press Ctrl+C to stop the jobs. |
| `scripts/run_producer.sh` | Replay CSV rows into Oracle while the pipeline is running. It reads `data/*.csv` by default. |
| `scripts/init_oracle_payments.sh` | Initialize the Oracle payment schema separately if needed. `run_pipeline.sh` already calls it. |
| `scripts/reset_kafka.sh` | Recreate the two Kafka topics if a reset is needed. Stop the pipeline and archive the entire `lakehouse/` directory first. |
| `scripts/reset_oracle.sh` | Delete this project's Oracle catalog, orders, payments, processed-event history, and outbox rows. Stop the producer and pipeline first. The Oracle schema remains in place. |

For your own CSV files, place them in `data/` and run:

```bash
bash scripts/run_producer.sh --max-events 1000
```

Remove `--max-events` to replay all rows. Use `--speed 60` to replay at 60 times the event-time rate; the default is 600. Replaying the same CSV rows keeps their Oracle event IDs, so it does not create new orders.

To reset Kafka after archiving the lakehouse, keep Kafka running and execute:

```bash
bash scripts/reset_kafka.sh
```

This resets Kafka topics only. Oracle retains its orders and processed-event history, so previously ingested CSV rows remain deduplicated.

For a clean replay of the same CSV, stop the pipeline and producer, archive the entire `lakehouse/` directory, then reset both Kafka and Oracle before starting the pipeline again:

```bash
bash scripts/reset_kafka.sh
bash scripts/reset_oracle.sh
bash scripts/run_pipeline.sh
```

## Recommendation extension

Recommendation code is in [`recommendation/`](recommendation/), with the Flink
job in [`flink-recommendation/`](flink-recommendation/). See the
[implementation status](docs/RECOMMENDATION_IMPLEMENTATION.md) and
[runbook](docs/RECOMMENDATION_RUNBOOK.md) for the data flow, setup, and current
limits. The isolated functional check is `bash scripts/smoke_recommendation.sh`
after activating the `ecommerce` conda environment and installing
`requirements-recommendation.txt`.
