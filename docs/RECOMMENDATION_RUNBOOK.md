# Recommendation runbook

Run from this project directory with the project virtual environment (`.venv`).
The default lakehouse path is `./lakehouse`. Set `ECOMMERCE_LAKEHOUSE_ROOT`
only when the lakehouse is in another directory:

```bash
source .venv/bin/activate
python -m pip install -r requirements-recommendation.txt
python -m recommendation.cli inspect --config configs/recommendation.yaml
```

Do not use a reset script as part of recommendation setup. The `inspect`
command reads the current Silver Delta version, CDF property, event range,
and row count. Choose a business cutoff covered by the ingested Silver data.
The `--source-frontier` value is an operator assertion that all input through
that event time has arrived; `max(event_time)` alone does not prove coverage.

## Offline first month and later streaming months

The source CSV with the earliest event timestamp is the offline training month.
It is not written to Oracle or Kafka. Build its bounded canonical dataset and
train the initial model before starting the stream:

```bash
bash scripts/prepare_first_month_training.sh
bash scripts/setup_recommendation.sh
bash scripts/train_first_month_model.sh
```

The output is under `data/training/`; the session-preserving sampler selects
at most 12,000 events, below the local replay/query limit. Set
`RECO_TRAINING_MAX_EVENTS` to raise it, up to 100,000, after measuring the
run. Review the printed
evaluation. To activate a model only when it reaches a minimum quality bar:

```bash
RECO_ACTIVATE_MODEL=1 RECO_MIN_NDCG_AT_20=0.01 \
  bash scripts/train_first_month_model.sh
```

`scripts/run_producer.sh` excludes that earliest CSV by default, so it streams
only subsequent months. Set `ECOMMERCE_EXCLUDE_TRAINING_MONTH=0` only for an
intentional full replay.

## Bootstrap and publish

```bash
bash scripts/setup_recommendation.sh
python -m recommendation.cli backfill --config configs/recommendation.yaml \
  --as-of 2019-11-08T00:00:00Z --source-frontier 2019-11-09T00:00:00Z --dry-run
python -m recommendation.cli backfill --config configs/recommendation.yaml \
  --as-of 2019-11-08T00:00:00Z --source-frontier 2019-11-09T00:00:00Z
python -m recommendation.cli build-index --config configs/recommendation.yaml \
  --as-of 2019-11-08T00:00:00Z
python -m recommendation.cli materialize --config configs/recommendation.yaml \
  --bundle-version BUNDLE_FROM_BACKFILL --index-version INDEX_FROM_BUILD
```

The dates above are examples: replace them with coverage found in your Silver
table. `backfill` enables Delta CDF for future changes if the existing table
does not yet have it. A refresh must start from a successfully pinned bundle.

```bash
python -m recommendation.cli refresh --config configs/recommendation.yaml \
  --as-of 2019-11-08T01:00:00Z --source-frontier 2019-11-09T00:00:00Z
python -m recommendation.cli materialize --config configs/recommendation.yaml \
  --bundle-version NEW_BUNDLE
```

`refresh` uses the currently published PostgreSQL bundle as its base. It
persists affected CDF keys before new output tables and resumes completed
Delta stages on retry. `materialize` preserves an older neighbor index during forward hourly
publishing. Building a new index daily keeps co-visitation fresh. To roll a
bundle back, rerun `materialize` with the older bundle version; the operation
is transactional and clears a model/index that could contain future data.

## Online stream and API

Kafka runs in the main Compose stack. Flink JobManager and TaskManager are
declared there under the `recommendation` profile; Spark jobs use the WSL
`spark-submit` binary. Install Maven 3.9+ on the WSL host, then:

```bash
bash scripts/run_recommendation.sh build
bash scripts/fetch_jars.sh
docker compose --profile recommendation up -d flink-jobmanager flink-taskmanager
bash scripts/run_recommendation.sh start-online
bash scripts/run_recommendation.sh status
curl 'http://127.0.0.1:8000/v1/recommendations?user_id=101&limit=20'
bash scripts/run_recommendation.sh stop-online
```

`start-online` also starts the two Compose services if they are stopped.
The JAR build and connector download must finish before their first start.

`start-online` starts the Flink recommendation job, PostgreSQL projection
consumer, and API. It uses the same Kafka cluster as the existing pipeline.
On an 11 GB WSL host, run heavy Spark backfill/training sequentially with the
online stack; the integrated mode has not been benchmarked.
`stop-online` takes a Flink savepoint; a later start resumes from that
savepoint and keeps the same stream epoch. Do not remove the savepoint or
checkpoint while using that epoch. If all Flink state is lost, perform a
controlled new epoch bootstrap and update `reco_control.stream_epoch` before
starting an empty-state job. Check `logs/reco_projection.log`,
`logs/reco_api.log`, the Flink dashboard at port 8081, and the Kafka consumer
lag when the API shows stale context.

The projection tracks its PostgreSQL committed offsets in
`reco_projection_offsets`. Replayed Kafka messages can be processed again
without adding counters. Its Kafka group commits only after the DB transaction.

### Probability, threshold and response fields

`GET /v1/recommendations?user_id=&limit=&min_probability=&explain=` returns
`items` (each with `product_id`, `score`, `sources`, and with a calibrated
model `probability`, plus `explanation` when `explain=true`), `min_probability`,
`filtered_out`, `candidate_count`, `source_counts` and `fallback_reason`
(`new_or_ineligible_user`, `profile_expired`, `session_stale`,
`below_min_probability`, `model_unavailable`). `calibration.json` sits next to
the model (`recommendation.cli calibrate`); restart the API after activating a
model so it loads the new curve. The default threshold is `RECO_MIN_PROBABILITY`
(0 = off; 0.01 is a sensible start). The demo UI (`uvicorn ui.app:app --port 8088`)
shows all of this; see `ui/README.md`.

## Scheduled features

After the first bundle is published, write a *verified* frontier time to
`recommendation-state/source-frontier.txt`, for example:

```bash
printf '%s\n' '2019-10-09T00:00:00Z' > recommendation-state/source-frontier.txt
python -m recommendation.cli schedule --config configs/recommendation.yaml \
  --frontier-file recommendation-state/source-frontier.txt --once --dry-run
python -m recommendation.cli schedule --config configs/recommendation.yaml \
  --frontier-file recommendation-state/source-frontier.txt
```

The scheduler runs one hourly refresh per interval and builds an index at UTC
midnight. Update the frontier file only after ingestion coverage is confirmed.
The current incremental refresh still rewrites derived bundle tables and can
take longer than an hour on large data; measure it before leaving the
scheduler unattended.

After each later month has finished streaming and Silver coverage is verified,
use the monthly command. It refreshes/publishes features and trains/evaluates
from the completed CSV month:

```bash
bash scripts/monthly_recommendation_refresh.sh \
  2019-12-01T00:00:00Z 2019-12-01T00:00:00Z 2019-Nov.csv
```

Pass `--activate-model` and set `RECO_MIN_NDCG_AT_20` only when automatic
activation is intended. The command needs the completed CSV's timestamp range
to include at least the configured 24-hour label horizon.

Once the API is serving, run `bash scripts/benchmark_recommendation.sh 101 100`
to record a single-client p50/p95/p99 probe in `logs/reco_benchmark.json`.
This does not replace the full ingest, state, batch, memory, and quality
benchmark required by the specification.

## Bounded replay and model lifecycle

The reference replay takes canonical `Event` JSONL (`category_key` and
`brand_key` fields), at most 100,000 events. The monthly scripts create this
input from one CSV. The input must include purchase events through the
verified label horizon:

```bash
python -m recommendation.cli replay --config configs/recommendation.yaml \
  --input-events /path/to/events.jsonl --from 2019-10-01T00:00:00Z \
  --to 2019-10-10T00:00:00Z --observed-until 2019-10-12T00:00:00Z \
  --dataset-version demo-v1
python -m recommendation.cli finalize-labels --dataset-version demo-v1
python -m recommendation.cli train --dataset-version demo-v1
python -m recommendation.cli evaluate --dataset-version demo-v1 \
  --model-version MODEL_FROM_TRAIN
python -m recommendation.cli activate-model --dataset-version demo-v1 \
  --model-version MODEL_FROM_TRAIN
```

Use an older model version with `activate-model` to roll a model back. The API
checks the artifact checksum and feature order when it reloads a model.

## Validation performed in this workspace

For a single isolated fixture run from Delta events through the API and a
synthetic model reload, use `bash scripts/smoke_recommendation.sh`. It starts
a throwaway PostgreSQL cluster or container and leaves existing services and
lakehouse data untouched.

- Python reference tests and Spark session semantic fixture.
- Spark 3.5.8 + Delta 3.3.2 immutable bundle and index write/read on an
  isolated fixture.
- Affected-key refresh matched full recomputation for newly visible events,
  CDF update touching old/new users/products, CDF delete, and an identical
  retry on small fixtures. The opt-in regression test is
  `RECO_RUN_SLOW=1` with `tests/recommendation/test_incremental.py` under
  `spark-submit`; expiry comparison is included there.
- PostgreSQL 18 temporary cluster: migration, bundle materialization,
  projection replay/tombstone, API fallback/profile/model responses.
- Flink 1.20.3 Maven module compilation and Java session boundary tests.
- LightGBM LambdaRank training and evaluation on a synthetic temporal split.
- One-command isolated smoke passed with 5 fixture events through Delta,
  published-base CLI refresh, PostgreSQL, API and a synthetic LightGBM model
  reload. This checks wiring, not recommendation quality.
- The opt-in append/update/delete/expiry equality test passed against full
  recomputation; it took about 12 minutes on this WSL filesystem.
- A reference replay test verified that adding a future product leaves
  earlier candidate lists and feature vectors unchanged.

The Docker stack was not available in this agent environment, so the live
Flink/Kafka end-to-end path and full historical dataset benchmark remain
unverified.
