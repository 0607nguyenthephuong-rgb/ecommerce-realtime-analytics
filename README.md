# Ecommerce Realtime Analytics

A local ecommerce recommendation system with Kafka event streaming. The
default path trains once from historical CSV data, then predicts again for a
user after every new streamed event.

## Data flow

```text
Historical first-month CSV
  └── offline trainer ──► LightGBM model + product catalogue + long-term profiles
                                      │                         │
                                      ▼                         ▼
                                  PostgreSQL serving tables

Website API / later-month CSV ──► Kafka: ecommerce.events.replay
                                      │
                                      ▼
                         lightweight recommendation worker
                           ├── update short-term user session
                           ├── retrieve candidates
                           ├── score with the trained model
                           └── save one recommendation result per event
                                      │
                                      ▼
                                PostgreSQL → API response
```

`purchase` is a behavioural signal in this project, not a real payment
authorization. A client retry must reuse the same `event_id`; the worker keeps
an idempotency ledger so the same event does not update the session twice.

## Project structure

```text
ecommerce/
├── data/                 # Local input CSV files, e.g. 2019-Oct.csv / 2019-Nov.csv from Kaggle (not tracked by Git)
├── examples/             # Small sample CSV for a quick run
├── ingestion/            # Optional legacy Oracle payment simulation
├── notebooks/            # Read-only Bronze, Silver, and Gold inspection
├── producer/             # Legacy Oracle CSV replay and outbox relay
├── streaming/            # Spark Bronze, Silver, and Gold jobs
├── recommendation/       # Feature batches, retrieval, training, API
│   └── semantic/          # Optional offline vLLM enrichment and vector index publisher
├── flink-recommendation/ # Flink session and trending job
├── configs/              # Recommendation settings
├── deploy/               # PostgreSQL migration and Flink configuration
├── scripts/              # Pipeline, producer, recommendation commands
├── tests/                # Pipeline, payment and recommendation checks
├── lakehouse/            # Generated tables and streaming checkpoints
├── logs/                 # Generated job logs
├── docker-compose.yml    # Kafka, PostgreSQL, optional Oracle and Flink profile
├── requirements.txt      # Pipeline Python dependencies
└── requirements-recommendation.txt # Recommendation Python dependencies
```

## Optional semantic recommendation branch

The base CSV only carries product IDs, category, brand and price. It does not
contain trustworthy titles, descriptions, specifications or images. Supply a
separate product catalog CSV with `product_id` and at least one of `title`,
`description`, `specifications`, or `image_url`. Optional columns are `category`,
`brand`, and `available` (`true` or `false`). A one-product wiring example is
in `examples/product_catalog.csv`; use real catalog metadata for evaluation.
The example leaves `image_url` empty; add a real image URL before testing
vision enrichment.

```text
Catalog CSV (text and optional image)
    ├── raw text ────────────────────────────────► Sentence Transformer ─► raw vector
    └── vLLM (offline description + attributes) ─► Sentence Transformer ─► enriched vector
                                                                        │
                                                                        ▼
                                                          PostgreSQL + pgvector
                                                                        │
                                     asynchronous index publisher: availability,
                                     nearest neighbors, versioned replay snapshot
                                                                        │
Kafka event ─► session + profile ─► behavioral candidates + semantic candidates
                                         └────────► candidate fusion ─► LightGBM ─► Top-K
```

vLLM runs only during catalog updates. Use a text model for text-only rows and
a vision-capable vLLM model if `image_url` is present. The worker requests a
structured JSON description and attributes; text-only attributes and
descriptive terms must be grounded in source text or that product is skipped.
Images require human review or an independent visual validator before using
the generated claims in a production catalog. The online worker never calls
vLLM or Sentence Transformers.

The temporary vision model is `HuggingFaceTB/SmolVLM-500M-Instruct`. It accepts
text and one product image and produces text; the worker asks it for a JSON
description and attributes. It is an inexpensive experiment model, so review
visual claims before trusting them. The embedding model remains
`sentence-transformers/all-MiniLM-L6-v2` and embeds the generated text, not
the image pixels. The `raw` experiment never calls vLLM, even if
`RECO_VLLM_MODEL` is set.

Install the optional embedding dependencies in the offline worker environment.
In another terminal with a compatible GPU, install/start the vLLM server:

```bash
python -m pip install vllm
vllm serve HuggingFaceTB/SmolVLM-500M-Instruct \
  --host 127.0.0.1 --port 8001 --max-model-len 4096 \
  --limit-mm-per-prompt '{"image": 1}'
```

The worker checks `/v1/models` before processing the first changed product. Its default URL
is `http://localhost:8001/v1`. Set `RECO_VLLM_URL` and `RECO_VLLM_MODEL` only
when using another server or model. The vLLM server must be able to fetch each
`image_url`; local filesystem paths need an explicit vLLM media-path setting.

```bash
conda activate ecommerce
python -m pip install -r requirements-semantic.txt
docker compose up -d postgres kafka

# Experiment A: embeddings of original catalog text; no generative model call.
bash scripts/enrich_product_catalog.sh /path/to/catalog.csv raw

# Experiment B: embeddings of text augmented by the default SmolVLM model.
bash scripts/enrich_product_catalog.sh /path/to/catalog.csv enriched
```

Offline enrichment processes 64 catalog rows per batch by default. Up to 4
vLLM requests run concurrently within that bounded batch; the vLLM server can
schedule them together. Sentence Transformers encodes each batch of raw text
and each batch of enriched text in separate batched calls. Unchanged products
are skipped by source hash. Temporary vLLM HTTP/network errors are retried up
to 3 times with backoff; invalid model output is reported and left for a later
rerun. The script exits with an error if any products failed, so it does not
publish a partial new index. Progress and products per second are printed for
each batch. Tune concurrency to available GPU memory, for example:

```bash
bash scripts/enrich_product_catalog.sh /path/to/catalog.csv enriched \
  --batch-size 32 --vllm-concurrency 2 --vllm-max-tokens 192 \
  --vllm-max-input-chars 3000
```

When vLLM and embeddings share one GPU, the worker defaults the embedding
model to CPU to avoid keeping both models on that GPU. Use
`--embedding-device cuda` only when memory allows it. Batch logs report vLLM
time and embedding time separately so these settings can be tuned from actual
throughput rather than guessed.

The script prints a versioned `recommendation-state/semantic/*-VERSION.jsonl`
snapshot. Set `RECO_SEMANTIC_SNAPSHOT` to the snapshot for the experiment you
want and keep it unchanged while training. Train a **new** model and start
the API/worker with the same flag; the feature schema now includes
`retrieval_semantic` and `semantic_similarity`, so older model artifacts are
incompatible and must be retrained.
For historical evaluation, build the catalog snapshot only from metadata that
was already available at that training cutoff; otherwise product descriptions
from the future would leak into the replay.

```bash
export RECO_SEMANTIC_ENABLED=1
export RECO_SEMANTIC_SNAPSHOT="$PWD/recommendation-state/semantic/raw_neighbors-VERSION.jsonl"
RECO_DATASET_VERSION=first-month-semantic-raw-v1 RECO_ACTIVATE_MODEL=1 \
  bash scripts/train_first_month_model.sh
bash scripts/run_simple_recommendation.sh
```

For a comparison, repeat with the enriched snapshot and a different dataset
version, then compare candidate Recall@K, NDCG@K and API p95 latency against
the behavioral baseline. Do not change the snapshot between training and
evaluation. Only one semantic index version is published for online serving
at a time; republish the matching mode before switching the API to a different
snapshot/model pair. The API fails if its snapshot version and published index
differ. Existing `reco_product` rows provide session/product features;
new catalog-only products can enter semantic retrieval with missing behavioral
features until events arrive.

The index publisher runs outside the request path. New products are searchable
as soon as their embedding is published. `available=false` or an inactive
serving catalog row marks them inactive but retains embeddings. A later catalog
update can reactivate them without rerunning vLLM if the source has not changed.
Low interaction counts alone do not deactivate products. The publisher builds
at most 40 vector neighbors per product by default and stores those results in
`reco_semantic_neighbors`; serving reads the materialized neighbors, which
avoids a vector search on every event. Run the publisher again after catalog
updates. For a large catalog, benchmark this offline build and consider
incremental refresh of only changed products.

The `lakehouse/` and `logs/` directories are created at runtime and are not tracked by Git.

## Simple online recommendation (recommended)

This is the smallest useful path. It does not start Oracle, Spark, or Flink.
The first command trains the model and builds the initial product/candidate
catalogue from the first CSV month. The second command runs one API process.

```bash
python3 -m venv .venv && source .venv/bin/activate   # once; later: source .venv/bin/activate
python -m pip install -r requirements.txt -r requirements-recommendation.txt
bash scripts/train_simple_recommendation.sh
bash scripts/run_simple_recommendation.sh
```

To run the test suite, install the test set instead
(`python -m pip install -r requirements-test.txt`) and run `python -m pytest tests/`.
The Spark and Oracle tests under `tests/` need Spark/Delta and a running Oracle;
the recommendation unit tests do not.

Two settings worth knowing before using real traffic:

- `clock.mode` in `configs/recommendation.yaml` is `replay` by default, which
  suits replaying old CSV months. With real users switch it to `live`, otherwise
  sessions and profiles are never reported stale or expired. Read the comment
  at the top of that file before changing it: it changes `config_hash`, and an
  incremental refresh then requires an explicit backfill.
- The worker deletes online idempotency/result rows older than 7 days
  (`RECO_ONLINE_EVENT_RETENTION_DAYS`). An event id retried after that window is
  processed again.

The Oracle container is legacy and large, so it only starts when named
(`docker compose up -d oracle`); a plain `docker compose up -d` skips it.

For each browser event, call one endpoint. Its response includes the new
recommendations immediately:

```bash
curl -X POST http://127.0.0.1:8000/v1/events \
  -H 'content-type: application/json' \
  -d '{"event_id":"browser-0001","user_id":101,"product_id":123,"event_type":"view","price":"99.90"}'
```

Kafka is the input stream. Its lightweight recommendation worker consumes each
event, updates that user's short session in PostgreSQL, runs inference, and
stores the result by `event_id`. The API waits up to two seconds for that
result before replying; if the worker is busy it returns `result_url`, which
the client can poll. The model is not retrained per event. Use the larger
Spark/Flink flow below only when you want lakehouse analytics or the advanced
streaming implementation.

## How the recommendation system works

### 1. Offline training and serving bootstrap

The earliest CSV month is reserved as historical data. With the supplied data,
this is `2019-Oct.csv`. `train_simple_recommendation.sh` converts it to a
bounded canonical JSONL file, creates session-based ranking examples, trains a
LightGBM ranker, evaluates it, and activates it when NDCG@20 meets the
configured threshold. It then bootstraps the serving database without Spark:

| Serving data | How it is built from the first-month CSV | PostgreSQL table |
| --- | --- | --- |
| Product catalogue | Latest price and observed active products | `reco_product` |
| Popular items | Weighted views, carts, and purchases | `reco_bundle_trending` |
| Item neighbours | Products co-occurring in source sessions | `reco_item_neighbors` |
| Category / brand candidates | Popular products per category or brand | `reco_category_candidates`, `reco_brand_candidates` |
| Long-term user profile | Historical category/brand affinity, active days, sessions, purchase evidence | `reco_user_profile` |
| Model pointer | Active model, catalogue, and neighbour-index versions | `reco_control` |

The model does not choose products from the full catalogue. First, candidate
retrieval gathers related items from the user’s recent items, category/brand
affinity, repeat behaviour, and trending items. Then the model ranks those
candidates with product features, the long-term profile, and the current
session features.

### 2. Long-term profile versus session profile

The long-term profile is stable historical knowledge built from the training
month. It records preferences such as category and brand affinity, interaction
evidence, active days, completed sessions, and purchase statistics. It is used
for personalisation even if the user has no current session.

The short-term session is changed on every streamed event. It contains recent
positive products, cart contents, products purchased during the session,
event counts, elapsed session time, and category/brand affinity. A new session
starts after 30 minutes without an event. It is stored in `reco_rt_session`.

### Long-term decay and profile deletion

Long-term preferences must not make a user look permanently interested in a
category they viewed months ago. Before a new event is added, historical
evidence is decayed exponentially:

```text
decayed_evidence(t) = previous_evidence × 0.5^(elapsed_days / half_life_days)
new_evidence        = decayed_evidence(t) + event_weight
```

Event weights are `view=1`, `cart=3`, `purchase=6`, and
`remove_from_cart=0`. Category and brand preference mass use the same decay
before the new event weight is added and normalised. The default values in
`configs/recommendation.yaml` are deliberately conservative:

| Setting | Default | Meaning |
| --- | ---: | --- |
| `profile.half_life_days` | 14 | Evidence halves every 14 days without activity. |
| `profile.history_days` | 60 | An inactive profile expires after 60 days. |
| `profile.minimum_decayed_evidence` | 2.0 | A mature profile below this evidence floor is deleted. |
| `profile.minimum_profile_age_days` | 7 | Grace period so a new user can collect several events. |

The worker runs cleanup every 100 consumed events. It deletes a profile when
it is past its expiry or, after the grace period, its calculated decayed
evidence falls under the configured floor. A later event creates a fresh
profile again.

### 3. What happens for every Kafka event

```text
Kafka event (view/cart/remove_from_cart/purchase)
  → insert event_id into reco_online_event; duplicates become no-ops
  → update reco_rt_session for that user
  → retrieve candidates from PostgreSQL
  → build model features from session + long-term profile + product data
  → LightGBM predict and rank candidates
  → save JSON result in reco_online_recommendation
  → API returns it for that event_id
```

`reco_online_recommendation` is the answer table: one row per event and a JSON
payload containing the selected products, scores, model version, and serving
metadata. Kafka remains the durable input stream; PostgreSQL is the serving
store.

### 4. Simple-mode processes

`run_simple_recommendation.sh` starts exactly these processes:

```text
Kafka container                 event transport
PostgreSQL container            profiles, sessions, and results
recommendation.online_consumer  Kafka → session update → prediction
FastAPI                         accepts events and exposes results
```

Oracle, Spark, and Flink are not started in this mode.

## Run the full simple streaming flow

Run all commands from the repository root with the project virtual environment
(`.venv`, `source .venv/bin/activate`) active.

### One-time setup and training

```bash
cd /path/to/ecommerce-realtime-analytics
source .venv/bin/activate

# Only needed once for this environment.
python -m pip install -r requirements.txt -r requirements-recommendation.txt

# Uses the earliest CSV month only; it also starts Kafka/PostgreSQL as needed.
bash scripts/train_simple_recommendation.sh
```

The training command prints model evaluation and creates the initial serving
catalogue. Do not send the first month to the online stream: it is the training
baseline.

### Start the stream consumer and API

```bash
bash scripts/run_simple_recommendation.sh
```

Verify that both API and worker are alive:

```bash
curl http://127.0.0.1:8000/health/live
tail -f logs/reco_simple_worker.log
```

Stop both local serving processes when needed:

```bash
bash scripts/run_simple_recommendation.sh stop
```

### Stream later CSV months into Kafka

Open a second terminal:

```bash
cd /path/to/ecommerce-realtime-analytics
source .venv/bin/activate

# The earliest training month is excluded automatically.
bash scripts/run_online_producer.sh --speed 100
```

Every CSV row is now a Kafka event and is predicted independently by the
worker. `--speed 100` is easier to observe; use a larger value when testing
throughput. This command is a simulator. A real website sends the same event
shape to the API instead.

### Send a real-time event and receive its recommendation

```bash
curl -X POST http://127.0.0.1:8000/v1/events \
  -H 'content-type: application/json' \
  -d '{
    "event_id":"user-101-view-001",
    "user_id":101,
    "product_id":5812128,
    "event_type":"view",
    "price":"4.73",
    "user_session":"browser-session-01"
  }'
```

The API waits up to two seconds for the Kafka worker. Usually it returns
`status: processed` and a `recommendations.items` array. If it returns
`status: accepted`, poll the supplied URL:

```bash
curl http://127.0.0.1:8000/v1/events/user-101-view-001/recommendations
```

The interactive version of the same API is at <http://127.0.0.1:8000/docs>.

### Inspect stored events, sessions, and predictions

```bash
docker exec -it ecommerce-postgres psql -U ecommerce -d ecommerce
```

```sql
SELECT event_id, user_id, generated_at, payload->'items' AS recommended_items
FROM reco_online_recommendation
ORDER BY generated_at DESC
LIMIT 20;

SELECT user_id, last_event_time, payload->'recent_items' AS recent_items,
       payload->'current_cart' AS current_cart
FROM reco_rt_session
ORDER BY last_event_time DESC
LIMIT 20;
```

## Full analytics pipeline (optional)

Use WSL or Linux with Docker Compose, Java for local Spark, Spark 3.5.8
(`spark-submit` on `PATH`), Maven 3.9+, and the project virtual environment (`.venv`).
Run commands from the repository root. The Flink service uses the
`recommendation` Compose profile; Spark runs on the WSL host. Install both
dependency sets once:

```bash
source .venv/bin/activate
python -m pip install -r requirements.txt -r requirements-recommendation.txt
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"
export PYSPARK_DRIVER_PYTHON="$VIRTUAL_ENV/bin/python"
docker compose up -d kafka postgres
```

PostgreSQL is exposed to the WSL host on `127.0.0.1:5433`; Docker services
use `postgres:5432` internally. This avoids a collision with a local host
PostgreSQL that commonly occupies port 5432.

Repeat the `source .venv/bin/activate` and two `PYSPARK_*` exports in each new terminal
that runs Spark.

### 1. Reserve the first CSV month for offline model training

The earliest CSV month is not sent to Kafka, Bronze, Silver, or Gold.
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

### 2. Start continuous online ingestion (no Oracle)

In terminal 1, start the three Spark streaming jobs. It starts Kafka, stops an
optional running Oracle container (its data volume is preserved), and does not
run the outbox relay. Keep this terminal open:

```bash
bash scripts/run_online_pipeline.sh
```

In production, the web or mobile backend posts each interaction to the API
after step 4. For a local demo, terminal 2 replays later CSV months directly
to Kafka. `run_online_producer.sh` excludes the same earliest training CSV, so
with the included data it starts from `2019-Nov.csv`:

```bash
source .venv/bin/activate
bash scripts/run_online_producer.sh --speed 100000
```

For a three-row wiring test using the small `examples/` folder, turn off the
training-month exclusion because it only contains one file:

```bash
ECOMMERCE_DATA_DIR=examples ECOMMERCE_EXCLUDE_TRAINING_MONTH=0 \
  bash scripts/run_online_producer.sh --max-events 3 --speed 1000000
```

For your own data, put sorted CSV files in `data/`. Use `--max-events` to
limit a test replay. Set `ECOMMERCE_EXCLUDE_TRAINING_MONTH=0` only when you
intentionally want to stream every CSV, including the offline training month.
Wait for the simulator to finish and for Bronze/Silver/Gold logs to stop
reporting new batches. Inspect `logs/bronze.log`, `logs/silver.log`, and
`logs/gold.log`. The sample CSV demonstrates wiring only; it is too small for
personalized recommendations.

### 3. Build and publish the first recommendation bundle

On an 11 GB WSL host, stop terminal 1 with Ctrl+C after Silver catches up so
the Spark backfill has room. Activate the environment in a new terminal and
inspect the Silver version, date range, and row count:

```bash
source .venv/bin/activate
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"
export PYSPARK_DRIVER_PYTHON="$VIRTUAL_ENV/bin/python"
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

Without the Kafka and Spark streaming jobs, `python scripts/load_sample_to_silver.py` writes the offline training sample (`data/training/2019-Oct.jsonl`) into the Silver table, so the three commands above run on the same events the model was trained on (use `2019-11-01T00:00:00Z` for both values). It refuses to overwrite an existing Silver table.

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
curl -X POST http://127.0.0.1:8000/v1/events \
  -H 'content-type: application/json' \
  -d '{"event_id":"browser-0001","user_id":101,"product_id":123,"event_type":"view","price":"99.90","user_session":"session-abc"}'
curl 'http://127.0.0.1:8000/v1/recommendations?user_id=101&limit=20'
```

After the Spark backfill in step 3, restart `bash scripts/run_online_pipeline.sh`
in a separate terminal. Keep it running with the API and Flink job for live
traffic. The API response is eventually consistent: Flink needs a few seconds
to consume and project a newly accepted event.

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

The event API, Flink, and Spark jobs should remain running while clients are
active. The initial model is trained once from the offline month; feature
bundles and models are refreshed after completed months, not per request.

Running Spark ingestion, Spark backfill, Flink, and model training at once has
not been benchmarked on an 11 GB WSL host. Run heavy stages sequentially
there; a continuously integrated deployment needs a resource benchmark. To
ingest new events while Flink remains online, keep the API and Spark ingestion
jobs running.

## Inspect the lakehouse

Open [`notebooks/inspect_lakehouse.ipynb`](notebooks/inspect_lakehouse.ipynb) in VS Code with the `ecommerce` Python kernel. The notebook reads Bronze as Parquet and Silver/Gold as Delta tables, then shows schemas, row counts, sample records, and Parquet file paths. It does not write to the lakehouse. One-time kernel setup, if needed:

```bash
source .venv/bin/activate
python -m pip install ipykernel
python -m ipykernel install --user --name ecommerce --display-name "Python (ecommerce)"
```

## Script guide

Run these commands from the project root, after activating the virtual environment (`source .venv/bin/activate`):

| Script | When to run it |
| --- | --- |
| `scripts/train_simple_recommendation.sh` | One-time simple setup: train/activate from the first CSV month and bootstrap the serving catalogue/index without Spark. |
| `scripts/run_simple_recommendation.sh [start\|stop]` | Start or stop Kafka-backed simple recommendation worker and API. |
| `scripts/run_online_pipeline.sh` | Start direct Kafka → Bronze → Silver → Gold ingestion. This is the normal online path and does not start Oracle. Keep this terminal open; press Ctrl+C to stop the jobs. |
| `scripts/prepare_first_month_training.sh` | Create canonical offline events from the earliest source month; this CSV remains outside the stream. |
| `scripts/train_first_month_model.sh` | Replay, label, train and evaluate the first LightGBM model. Set `RECO_ACTIVATE_MODEL=1` to activate after review. |
| `scripts/run_online_producer.sh` | Replay later CSV rows directly into Kafka for a local online-stream simulation. It excludes the earliest source month by default. |
| `scripts/monthly_recommendation_refresh.sh` | Refresh/publish features and retrain from a completed streamed CSV month. |
| `scripts/run_pipeline.sh` and `scripts/run_producer.sh` | Optional legacy Oracle payment/outbox simulation; not required for recommendation. |
| `scripts/reset_kafka.sh` | Recreate the two Kafka topics if a reset is needed. Stop the pipeline and archive the entire `lakehouse/` directory first. |
| `scripts/reset_oracle.sh` | Delete this project's Oracle catalog, orders, payments, processed-event history, and outbox rows. Stop the producer and pipeline first. The Oracle schema remains in place. |
| `scripts/setup_recommendation.sh` | Create recommendation PostgreSQL tables and Kafka topics. |
| `scripts/run_recommendation.sh build\|start-online\|status\|stop-online` | Build and manage the Flink recommendation job, projection consumer, and API. |
| `scripts/smoke_recommendation.sh` | Run an isolated Delta → PostgreSQL → API/model fixture without touching the existing lakehouse. |

For your own CSV files, place them in `data/` and run:

```bash
bash scripts/run_online_producer.sh --max-events 1000
```

Remove `--max-events` to replay all rows. Use `--speed 60` to replay at 60 times the event-time rate; the default is 600. Replaying the same CSV rows preserves their deterministic event IDs, which lets Silver deduplicate them.

To reset Kafka after archiving the lakehouse, keep Kafka running and execute:

```bash
bash scripts/reset_kafka.sh
```

This resets Kafka topics only. It does not reset PostgreSQL recommendation state or the optional Oracle simulation.

For a clean direct replay of the same CSV, stop the pipeline and producer,
archive the entire `lakehouse/` directory, then reset Kafka before starting
the direct pipeline again:

```bash
bash scripts/reset_kafka.sh
bash scripts/run_online_pipeline.sh
```

Scale limits and core contracts are listed under "Limits and contracts" at the
end of this file; the operating steps are in
[docs/RECOMMENDATION_RUNBOOK.md](docs/RECOMMENDATION_RUNBOOK.md). To verify the
wiring without changing existing services or lakehouse data, run
`bash scripts/smoke_recommendation.sh` after installing the recommendation
dependencies.

## Operating notes

- **Tests:** `python -m pip install -r requirements-test.txt`, then `python -m pytest tests/`. Oracle and Postgres integration tests skip themselves when the service or `RECO_TEST_POSTGRES_DSN` is missing. The Java part is tested with `cd flink-recommendation && mvn -o package`.
- **Worker and API:** `RECO_DB_POOL_MAX` (API connection pool, default 10) and `RECO_WORKER_COMMIT_EVERY` (Kafka commit batch, default 50) are documented in `.env.example`.
- **Retention:** `scripts/compact.sh` refuses a Delta retention shorter than 7 days unless `--allow-short-retention` is passed; run a recommendation refresh before the retention window ends. `scripts/materialize` keeps the active and previous bundle.
- **Flink SQL (real-time dashboards):** `scripts/flink_submit.sh` renders the SQL with `scripts/render_flink_sql.py`, skips jobs that already run, and `scripts/prune_rt_tables.sh [HOURS]` trims the `rt_*` tables.
- **Flink Java job:** invalid or too-late events are logged as warnings by the job; there are no `closed_sessions` / `late_events` topics any more.
- **Flink Java job and the shared cluster:** the job jar must not bundle its own Kafka connector (the cluster already has the shaded SQL connector in `/opt/flink/lib`), and `deploy/flink/conf/flink-conf.yaml` carries the Java 17 `--add-opens` flags. Both were needed for `bash scripts/run_recommendation.sh build` + `start-online` to work.
- **`checkpoint.pptx`** is a snapshot of the project at the course checkpoint (Oracle, outbox, Bronze/Silver/Gold). It does not describe the recommendation system.

## Limits and contracts

Core contracts
- Event-time cutoff is exclusive for features. Labels use future purchases after the query through the configured horizon and exclude censored queries.
- Calendar windows are UTC. Session gap is inclusive at exactly 30 minutes; finality waits for gap plus allowed lateness.
- A model is used only if its checksum and ordered feature registry match; otherwise the API ranks by retrieval score and reports `model_version: null`.
- Kafka delivery is at least once. The PostgreSQL projection is idempotent (absolute snapshots, revisions, epochs, DB-first offset commit); there is no end-to-end exactly-once claim.
- User category price moments are shrunk toward the population mean with `profile.price_prior_strength` pseudo-sessions, both in the training replay and in the serving materialization. `materialize` keeps the three previous profile versions per user in `reco_user_profile_history`.

Measured and known limits
- **Incremental refresh** (`scripts/benchmark_refresh.py`, synthetic Silver, 1% new events, local Spark, 4 GB driver): 200k events: backfill 100 s, refresh 93 s. 2M events: backfill 228 s, refresh 130 s. The new bundle is as large as the old one (about 540 MB at 2M events), because the derived tables are rewritten in full. Only the changed users and products are re-sessionized, so the saving is compute, not output size. Hourly refreshes of tens of millions of events are not proven; run the benchmark at your size first.
- The Python replay used for training is a bounded reference implementation (100,000 events, 5,000 queries, quadratic work); it is not a full-volume training pipeline.
- `schedule` advances one business hour per cycle from an operator-provided frontier file. Verified source frontiers and automatic retraining/promotion are not included; model training, evaluation and activation are explicit commands.
- A category trending scope is only re-emitted while that category receives events, so a quiet category keeps its last list until new events arrive. Global trending is unaffected.
- The Flink Java job was run on a real cluster (submit, invalid events, sessions, tombstones, savepoint restore, TaskManager kill, PostgreSQL restart). The Oracle path was verified against Oracle Database Free 23ai (schema init, payment integration test, `reset_oracle_fast.sh`); the outbox relay under sustained load was not.
- **Training output:** `recommendation.train` prints a progress table per epoch (one boosting round) to stderr: train/validation NDCG@10 and @20, the best validation score so far, elapsed time, then the best epoch and the top features by gain. Every model folder also gets `training_log.json` (full history and feature importance). Print every N epochs with `RECO_TRAIN_LOG_EVERY` (default 10).
- **Evaluation report:** `recommendation.cli evaluate` returns the model's Recall@20/NDCG@20, the same metrics for two baselines (`retrieval_rrf`, `popularity_7d`) and `candidate_recall`, the share of future purchases that retrieval put among the candidates (the ceiling for Recall). The same report is repeated under `by_user_group` for users with a usable long-term profile (`eligible`) and the rest (`not_eligible`), to judge whether the ranker should serve both.
- **Demo UI:** `uvicorn ui.app:app --port 8088`, then open `http://localhost:8088`. Six pages: architecture with live component status (green running, yellow switched off on purpose because Flink and Spark share the RAM, red down), flow 1 (an editable table of simulated payments with natural pacing, charts and fraud alerts, a button to clear history), flow 2 (two modes, returning customer with a long-term profile and new customer without one; product cards with calibrated probability, per-item explanation from LightGBM SHAP values, rank changes after simulated clicks, a pipeline strip and a side-by-side comparison), model results, the lakehouse and operations. See `ui/README.md`. Events simulated from the UI carry a time on the data clock (`data_as_of` or just after the user's last event); never send events stamped with the wall clock to a replay-mode dataset (the worker prunes profiles against `data_as_of` in replay mode as a safeguard). Helper endpoints of the API: `GET /v1/demo/users` (only users with at least one completed session), `GET /v1/users/{id}/state`, `GET /v1/products?ids=`, and `explain=true` on `/v1/recommendations`, whose response also reports `candidate_count` and `source_counts` (candidates per retrieval source).
- **Probability and minimum confidence:** LambdaRank scores only order items. `recommendation.cli calibrate` (also run by `train_recommendation_model.py`) fits a Platt curve on the validation period (all queries, so the share of positives is real) and saves `calibration.json` next to the model, with a reliability table and a threshold table measured on the test period. The API then adds `probability` to every item (chance it is carted or bought within 24 h) and drops items below `min_probability`, given per request (`?min_probability=0.02`) or as the default `RECO_MIN_PROBABILITY` (0 = off). If nothing passes, `items` is empty and `fallback_reason` is `below_min_probability`. Probabilities are small because a candidate is rarely bought (base rate about 0.07 %), so useful thresholds are around 0.01 to 0.05, not 0.5.
- **Training labels:** a candidate scores 2 if bought within the horizon, 1 if only added to the cart, else 0 (`training.label_gain`); Recall/NDCG still count purchases only. Training queries are taken at 1, 3, 6 and 12 positive events of a session (`training.query_positive_event_positions`).
- **Training and serving score candidates the same way:** both stores call `recommendation/candidate_policy.py`, and the replay computes the same product counters as the Spark bundle; `tests/recommendation/test_candidate_parity.py` guards this. Models trained before this change must be retrained.
- **Replay (training data):** `recommendation/replay.py` first finds every possible training query, then samples at most `resources.reference_query_cap` (5000) of them by a stable hash across the whole period (override once with `RECO_REPLAY_QUERIES`, e.g. `RECO_REPLAY_QUERIES=3000`), and prints `[replay] n/N queries ... est. remaining` to stderr. The item neighbour index is rebuilt once per day, like serving reuses the index of the last bundle. The dataset is written to `<name>.partial` and renamed when complete, so an interrupted replay can simply be rerun. Measured on 100k events: about 0.4 s per query on average, so 5000 queries take roughly 30 to 60 minutes.

