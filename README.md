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
                         ├── ecommerce.events.replay ──► Bronze ──► Silver ──► Gold analytics
                         │               │                        │
                         │               │                        └── Spark recommendation bundle/index
                         │               │                             └── PostgreSQL serving tables
                         │               └── Flink session/trending ──► recommendation topics
                         │                                               └── PostgreSQL projection
                         └── ecommerce.payments ──► declined payments

PostgreSQL ──► candidate retrieval + LightGBM or heuristic ──► FastAPI
```

The CSV producer sends events directly to Oracle. Oracle records orders and simulated payment outcomes, then stores publishable events in an outbox in the same transaction. The relay sends committed outbox events to Kafka. Successful purchases and shopping activity feed the analytics topic; declined payments use the payments topic.

Spark reads the analytics topic into **Bronze** (raw Parquet), validates and deduplicates records in **Silver** (Delta), and aggregates daily product metrics in **Gold** (Delta). Invalid records are written to a quarantine Delta table. Payment processing is a simulation; no external payment gateway is involved.

Recommendation has its own feature output under `lakehouse/gold_ml/`. A Spark
backfill builds historical user and product features from a pinned Silver
version. Flink consumes the same Kafka analytics topic for current sessions
and trending. PostgreSQL holds the published feature bundle and live
projections used by the API. Gold analytics and recommendation features serve
different purposes.

## Project structure

```text
ecommerce/
├── data/                 # Local input CSV files (not tracked by Git)
├── examples/             # Small sample CSV for a quick run
├── ingestion/            # Oracle schema and order/payment processing
├── notebooks/            # Read-only Bronze, Silver, and Gold inspection
├── producer/             # CSV replay and Oracle-to-Kafka outbox relay
├── streaming/            # Spark Bronze, Silver, and Gold jobs
├── recommendation/       # Feature batches, retrieval, training, API
├── flink-recommendation/ # Flink session and trending job
├── configs/              # Recommendation settings
├── deploy/               # PostgreSQL migration and Flink configuration
├── scripts/              # Pipeline, producer, recommendation commands
├── tests/                # Pipeline and payment checks
├── lakehouse/            # Generated tables and streaming checkpoints
├── logs/                 # Generated job logs
├── docker-compose.yml    # Oracle, Kafka, PostgreSQL, optional Flink profile
├── requirements.txt      # Pipeline Python dependencies
└── requirements-recommendation.txt # Recommendation Python dependencies
```

The `lakehouse/` and `logs/` directories are created at runtime and are not tracked by Git.

## Run the full pipeline

Use WSL or Linux with Docker Compose, Java for local Spark, Spark 3.5.8
(`spark-submit` on `PATH`), Maven 3.9+, and the `ecommerce` conda environment.
Run commands from the repository root. The Flink service uses the
`recommendation` Compose profile; Spark runs on the WSL host. Install both
dependency sets once:

```bash
conda activate ecommerce
python -m pip install -r requirements.txt -r requirements-recommendation.txt
export PYSPARK_PYTHON="$CONDA_PREFIX/bin/python"
export PYSPARK_DRIVER_PYTHON="$CONDA_PREFIX/bin/python"
docker compose up -d oracle kafka postgres
```

PostgreSQL is exposed to the WSL host on `127.0.0.1:5433`; Docker services
use `postgres:5432` internally. This avoids a collision with a local host
PostgreSQL that commonly occupies port 5432.

Repeat the `conda activate` and two `PYSPARK_*` exports in each new terminal
that runs Spark.

### 1. Reserve the first CSV month for offline model training

The earliest CSV month is not sent to Oracle, Kafka, Bronze, Silver, or Gold.
It becomes the initial training source. Create its bounded canonical JSONL
dataset, then train/evaluate the first model:

```bash
bash scripts/prepare_first_month_training.sh
bash scripts/setup_recommendation.sh
bash scripts/train_first_month_model.sh
```

The extractor chooses the file with the earliest event timestamp; with the
included data that is `2019-Oct.csv`. It keeps whole source sessions and writes
at most 12,000 events to `data/training/2019-Oct.jsonl`, which stays inside the
local replay/query limit. Set `RECO_TRAINING_MAX_EVENTS` to raise it, up to
100,000, after measuring the run. The training script evaluates the model but deliberately
does not activate it. After reviewing its metrics, rerun with:

```bash
RECO_ACTIVATE_MODEL=1 RECO_MIN_NDCG_AT_20=0.01 \
  bash scripts/train_first_month_model.sh
```

### 2. Stream only later CSV months through Oracle, Kafka, and the lakehouse

In terminal 1, start the Oracle outbox relay and all three Spark streaming
jobs. Keep this terminal open:

```bash
bash scripts/run_pipeline.sh
```

In terminal 2, replay CSV records into Oracle. `run_producer.sh` automatically
excludes the same earliest training CSV, so with the included data it starts
from `2019-Nov.csv`:

```bash
conda activate ecommerce
bash scripts/run_producer.sh --speed 100000
```

For a three-row wiring test using the small `examples/` folder, turn off the
training-month exclusion because it only contains one file:

```bash
ECOMMERCE_DATA_DIR=examples ECOMMERCE_EXCLUDE_TRAINING_MONTH=0 \
  bash scripts/run_producer.sh --max-events 3 --speed 1000000
```

For your own data, put sorted CSV files in `data/`. Use `--max-events` to
limit a test replay. Set `ECOMMERCE_EXCLUDE_TRAINING_MONTH=0` only when you
intentionally want to stream every CSV, including the offline training month.
Wait for the producer to finish, the Oracle outbox relay to publish its rows,
and Bronze/Silver/Gold logs to stop reporting new batches. Inspect
`logs/oracle_outbox.log`, `logs/bronze.log`, `logs/silver.log`, and
`logs/gold.log`. The sample CSV demonstrates wiring only; it is too small
for personalized recommendations.

### 3. Build and publish the first recommendation bundle

On an 11 GB WSL host, stop terminal 1 with Ctrl+C after Silver catches up so
the Spark backfill has room. Activate the environment in a new terminal and
inspect the Silver version, date range, and row count:

```bash
conda activate ecommerce
export PYSPARK_PYTHON="$CONDA_PREFIX/bin/python"
export PYSPARK_DRIVER_PYTHON="$CONDA_PREFIX/bin/python"
python -m recommendation.cli inspect
bash scripts/setup_recommendation.sh
```

Choose a UTC cutoff within the completed Silver data. Set the frontier only
after confirming all input through that time reached Silver; its maximum
`event_time` alone does not prove completeness. Replace the two values below
with timestamps for your replay:

```bash
export RECO_AS_OF=2019-10-01T00:45:00Z
export RECO_FRONTIER=2019-10-01T00:45:00Z
python -m recommendation.cli backfill \
  --as-of "$RECO_AS_OF" --source-frontier "$RECO_FRONTIER"
python -m recommendation.cli build-index --as-of "$RECO_AS_OF"
export RECO_BUNDLE_ID=replace_with_backfill_run_id
export RECO_INDEX_ID=replace_with_index_version
python -m recommendation.cli materialize \
  --bundle-version "$RECO_BUNDLE_ID" --index-version "$RECO_INDEX_ID"
```

The first two commands print the IDs used by `materialize`. The bundle and
index are stored under `lakehouse/gold_ml/`; `materialize` publishes them to
PostgreSQL. The example timestamps are illustrative, not a claim that your
current Silver table is complete through that time. Avoid reset scripts for
normal setup.

### 4. Start Flink and the recommendation API

```bash
bash scripts/run_recommendation.sh build
bash scripts/run_recommendation.sh start-online
bash scripts/run_recommendation.sh status
curl http://127.0.0.1:8000/health/ready
curl 'http://127.0.0.1:8000/v1/recommendations?user_id=101&limit=20'
```

`start-online` downloads Flink connector JARs, creates recommendation Kafka
topics and PostgreSQL tables, starts Flink via
`docker compose --profile recommendation`, and launches the projection
consumer and FastAPI. The Flink UI is at <http://127.0.0.1:8081>. To stop
the online jobs with a Flink savepoint, run
`bash scripts/run_recommendation.sh stop-online`.

### 5. Refresh features and retrain after each completed stream month

For an additional CSV batch, run the ingestion pipeline and producer again,
wait until Silver catches up, and choose a later verified cutoff. Then:

```bash
export RECO_NEXT_AS_OF=replace_with_later_UTC_timestamp
export RECO_NEXT_FRONTIER=replace_with_verified_UTC_frontier
python -m recommendation.cli refresh \
  --as-of "$RECO_NEXT_AS_OF" --source-frontier "$RECO_NEXT_FRONTIER"
export RECO_NEXT_BUNDLE_ID=replace_with_refresh_run_id
python -m recommendation.cli materialize --bundle-version "$RECO_NEXT_BUNDLE_ID"
```

At the end of each streamed month, run one monthly job after Silver catches
up. It refreshes features from Silver, rebuilds the neighbor index, publishes
the bundle, creates a bounded offline dataset from that month's CSV, and
trains/evaluates a new model:

```bash
bash scripts/monthly_recommendation_refresh.sh \
  "$RECO_NEXT_AS_OF" "$RECO_NEXT_FRONTIER" 2019-Nov.csv
```

Add `--activate-model` only after setting an acceptable metric threshold:

```bash
RECO_MIN_NDCG_AT_20=0.01 \
  bash scripts/monthly_recommendation_refresh.sh \
  "$RECO_NEXT_AS_OF" "$RECO_NEXT_FRONTIER" 2019-Nov.csv --activate-model
```

The script creates a monthly training source from the CSV itself, so training
does not need to collect a large Silver table into Python memory. Without an
activated model, the API uses the heuristic. See the
[recommendation runbook](docs/RECOMMENDATION_RUNBOOK.md) for CLI details.

Running Spark ingestion, Spark backfill, Flink, and model training at once has
not been benchmarked on an 11 GB WSL host. Run heavy stages sequentially
there; a continuously integrated deployment needs a resource benchmark. To
ingest new events while Flink remains online, the Oracle relay and Spark
ingestion jobs must also be running.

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
| `scripts/prepare_first_month_training.sh` | Create canonical offline events from the earliest source month; this CSV remains outside the stream. |
| `scripts/train_first_month_model.sh` | Replay, label, train and evaluate the first LightGBM model. Set `RECO_ACTIVATE_MODEL=1` to activate after review. |
| `scripts/run_producer.sh` | Replay later CSV rows into Oracle while the pipeline is running. It excludes the earliest source month by default. |
| `scripts/monthly_recommendation_refresh.sh` | Refresh/publish features and retrain from a completed streamed CSV month. |
| `scripts/init_oracle_payments.sh` | Initialize the Oracle payment schema separately if needed. `run_pipeline.sh` already calls it. |
| `scripts/reset_kafka.sh` | Recreate the two Kafka topics if a reset is needed. Stop the pipeline and archive the entire `lakehouse/` directory first. |
| `scripts/reset_oracle.sh` | Delete this project's Oracle catalog, orders, payments, processed-event history, and outbox rows. Stop the producer and pipeline first. The Oracle schema remains in place. |
| `scripts/setup_recommendation.sh` | Create recommendation PostgreSQL tables and Kafka topics. |
| `scripts/run_recommendation.sh build\|start-online\|status\|stop-online` | Build and manage the Flink recommendation job, projection consumer, and API. |
| `scripts/smoke_recommendation.sh` | Run an isolated Delta → PostgreSQL → API/model fixture without touching the existing lakehouse. |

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

The recommendation implementation and scale limits are documented in
[implementation status](docs/RECOMMENDATION_IMPLEMENTATION.md). To verify the
wiring without changing existing services or lakehouse data, run
`bash scripts/smoke_recommendation.sh` after installing the recommendation
dependencies.
