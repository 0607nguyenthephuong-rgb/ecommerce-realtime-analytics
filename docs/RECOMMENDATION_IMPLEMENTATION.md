# Recommendation implementation

## Data flow

```text
CSV replay -> Oracle payment/outbox -> Kafka analytics -> Bronze -> Silver Delta
                                      |                    |
                                      |                    +-> pinned Spark feature bundle
                                      |                         -> item neighbor index
                                      |                         -> PostgreSQL serving tables
                                      +-> Flink session/trending snapshots
                                           -> Kafka reco topics -> PostgreSQL projection
PostgreSQL snapshot -> shared retrieval and feature registry -> LightGBM or heuristic -> FastAPI
```

The recommendation code lives in `recommendation/`; the streaming Java job is
in `flink-recommendation/`. Existing payment metrics and Bronze/Silver/Gold
jobs keep their own checkpoints. Recommendation state uses `gold_ml/`,
`recommendation-state/`, Flink savepoints, and the new PostgreSQL tables.

The Spark bundle pins one Silver Delta version and one business cutoff.
Session keys use the same length-delimited SHA-256 serialization in Python,
Spark, and Java. Only completed sessions contribute to long-term profiles.
Current session and trending snapshots are delivered at least once; the
PostgreSQL projection uses absolute values, revisions, epochs, and DB-first
Kafka offset commits. API requests read one PostgreSQL repeatable-read
snapshot. Model artifacts include feature order and checksum verification.

## Status and limitations

- Backfill reads the complete pinned Silver snapshot. Refresh persists CDF
  old/new user/product keys, newly visible events, and sessions due for
  finalization; it re-sessionizes affected users and recounts affected
  products. It merges those absolute rows with the prior bundle and rebuilds
  expiry-sensitive profiles. The new immutable bundle still rewrites all
  derived tables, including raw pair-contribution rows, so large-volume
  hourly targets and the pair-IO constraint in the spec remain unproven.
- The Python historical replay is a bounded reference implementation with a
  100,000-event cap and quadratic work. It protects point-in-time semantics on
  fixtures; it is not a full-volume 20M-event training pipeline.
- Flink Java module compiles and tests its pure session grouping rules.
  Kafka/Flink restore, malformed-record handling, watermark behavior, and
  PostgreSQL projection have not been exercised together in Docker here.
- Price profiles use distinct positive/purchased item observations with
  event-time decay. Population price shrinkage and immutable historical
  profile child versions are not implemented yet.
- Materialization streams Spark rows in batches within one PostgreSQL
  transaction, but replaces the serving tables for a bundle. Very large
  serving sets need staging and changed-row publication.
- `schedule` advances one business hour per cycle from an operator-provided
  frontier file. A producer of verified source frontiers and automatic model
  retraining/promotion are not included. Model training/evaluation/activation
  are explicit commands.

These limits mean the implementation is suitable for local functional
integration and fixture evaluation, but it does not satisfy the complete
scale and correctness acceptance criteria in
`Recommendation_Implementation_Spec_Codex.md` yet.

## Existing Silver smoke

The existing Silver Delta table was read without changing it at pinned
version 9: 1,312 rows from 2019-10-01 00:00:00 to 00:52:29 UTC, with CDF
enabled. A temporary bundle at cutoff 00:50:00 UTC contained 1,262 events,
159 sessions, 692 session-item rows, 774 products, and 1,739 pair-day rows.
At the default eligibility thresholds, none of the 157 observed users was
eligible. This is a functional schema/transform smoke, not evidence of full
source completeness or a model-quality benchmark; its source frontier was
not independently verified.

## Core contracts

- Event-time cutoff is exclusive for features. Labels use future purchases
  after the query through the configured horizon and exclude censored queries.
- Calendar windows are UTC. Session gap is inclusive at exactly 30 minutes;
  finality waits for gap plus allowed lateness.
- A model is used only if its checksum and ordered feature registry match.
  The heuristic fallback exposes `model_version: null`.
- Kafka delivery is at least once. PostgreSQL projection is idempotent; no
  end-to-end exactly-once claim is made.
